#include "spill/codec.hpp"

#include <algorithm>
#include <openssl/evp.h>

namespace wk {

Tag tag(std::string_view value) {
    Tag result{};
    if (value.size() > result.size()) {
        throw std::logic_error("file tag exceeds eight bytes");
    }
    std::transform(value.begin(), value.end(), result.begin(), [](char ch) {
        return static_cast<Byte>(ch);
    });
    return result;
}

std::string hex(const Digest& digest) {
    constexpr char chars[] = "0123456789abcdef";
    std::string result;
    result.reserve(digest.size() * 2);
    for (Byte byte : digest) {
        auto value = std::to_integer<unsigned>(byte);
        result.push_back(chars[value >> 4]);
        result.push_back(chars[value & 15u]);
    }
    return result;
}

std::string decimal(Wide value) {
    constexpr std::size_t capacity = 40;
    std::array<char, capacity> buffer{};
    auto cursor = buffer.end();
    auto magnitude = static_cast<UWide>(value);
    if (value < 0) {
        magnitude = UWide(0) - magnitude;
    }
    do {
        *--cursor = static_cast<char>('0' + magnitude % 10);
        magnitude /= 10;
    } while (magnitude != 0);
    if (value < 0) {
        *--cursor = '-';
    }
    return {cursor, buffer.end()};
}

namespace {

UWide scale_power(unsigned decimals) {
    UWide scale = 1;
    for (unsigned index = 0; index < decimals; ++index) {
        scale *= 10;
    }
    return scale;
}

} // namespace

std::string decimal_fixed(Wide scaled, unsigned decimals) {
    if (decimals == 0) {
        return decimal(scaled);
    }
    const bool negative = scaled < 0;
    UWide magnitude = static_cast<UWide>(scaled);
    if (negative) {
        magnitude = UWide(0) - magnitude;
    }
    const UWide scale = scale_power(decimals);
    const UWide whole = magnitude / scale;
    const UWide fraction = magnitude % scale;
    std::string result;
    result.reserve(42 + decimals);
    if (negative) {
        result.push_back('-');
    }
    result += decimal(static_cast<Wide>(whole));
    result.push_back('.');
    unsigned emitted = 0;
    for (UWide place = scale / 10; place != 0; place /= 10, ++emitted) {
        result.push_back(static_cast<char>('0' + fraction / place % 10));
    }
    if (emitted != decimals) {
        throw std::logic_error("decimal fraction emitted the wrong number of digits");
    }
    return result;
}

std::optional<Wide> average_scaled(Wide sum, std::uint64_t count, unsigned decimals) {
    if (count == 0) {
        return std::nullopt;
    }
    if (decimals > max_average_decimals) {
        throw std::invalid_argument("average decimals must be between 0 and 6");
    }
    // Work on the magnitude so a negative half picks the even member symmetrically.
    const bool negative = sum < 0;
    UWide magnitude = static_cast<UWide>(sum);
    if (negative) {
        magnitude = UWide(0) - magnitude;
    }
    const UWide divisor = count;
    const UWide scale = scale_power(decimals);
    // Split into integer quotient and remainder before scaling so the products
    // stay inside 128 bits even for int64 extremes: every term is bounded by
    // the input magnitude times 10^6, far below 2^127.
    const UWide quotient = magnitude / divisor;
    const UWide remainder = magnitude % divisor;
    const UWide scaled_remainder = remainder * scale;
    UWide rounded = quotient * scale + scaled_remainder / divisor;
    const UWide fraction = scaled_remainder % divisor;
    const UWide twice_fraction = fraction * 2;
    if (twice_fraction > divisor) {
        rounded += 1;
    } else if (twice_fraction == divisor) {
        // Exactly half a scaled unit: round to the nearest even scaled value.
        if ((rounded & UWide{1}) != 0) {
            rounded += 1;
        }
    }
    return negative ? -static_cast<Wide>(rounded) : static_cast<Wide>(rounded);
}

std::uint64_t checked_add(std::uint64_t a, std::uint64_t b) {
    if (b > std::numeric_limits<std::uint64_t>::max() - a) {
        throw FormatError("integer overflow computing file position");
    }
    return a + b;
}

std::uint64_t checked_mul(std::uint64_t a, std::uint64_t b) {
    if (a != 0 && b > std::numeric_limits<std::uint64_t>::max() / a) {
        throw FormatError("integer overflow computing file size");
    }
    return a * b;
}

std::size_t as_size(std::uint64_t value) {
    if (value > std::numeric_limits<std::size_t>::max()) {
        throw FormatError("file field exceeds addressable memory");
    }
    return static_cast<std::size_t>(value);
}

void put_common(std::span<Byte> buffer, CommonHeader header) {
    std::copy(header.type.begin(), header.type.end(), buffer.begin());
    put_le<std::uint16_t>(buffer, 8, 1);
    put_le<std::uint16_t>(buffer, 10, 0x4c45);
    put_le(buffer, 12, header.header_bytes);
}

void check_common(std::span<const Byte> buffer, CommonHeader expected) {
    if (buffer.size() < common_header_bytes ||
        !std::equal(expected.type.begin(), expected.type.end(), buffer.begin())) {
        throw FormatError("unexpected file signature");
    }
    if (load_le<std::uint16_t>(buffer, 8) != 1 ||
        load_le<std::uint16_t>(buffer, 10) != 0x4c45 ||
        load_le<std::uint32_t>(buffer, 12) != expected.header_bytes) {
        throw FormatError("unsupported version, byte order, or header size");
    }
}

void put_digest(std::span<Byte> bytes, std::size_t offset, const Digest& digest) {
    auto target = bytes.subspan(offset, digest.size());
    std::copy(digest.begin(), digest.end(), target.begin());
}

Digest get_digest(std::span<const Byte> bytes, std::size_t offset) {
    Digest result{};
    auto source = bytes.subspan(offset, result.size());
    std::copy(source.begin(), source.end(), result.begin());
    return result;
}

void seal_crc(std::span<Byte> bytes) {
    const auto body = bytes.first(bytes.size() - sizeof(std::uint32_t));
    put_le(bytes, body.size(), Crc32::of(body));
}

void require_crc(std::span<const Byte> bytes, std::string_view subject) {
    if (bytes.size() < sizeof(std::uint32_t)) {
        throw FormatError(std::string(subject) + ": missing CRC32");
    }
    const auto body = bytes.first(bytes.size() - sizeof(std::uint32_t));
    if (Crc32::of(body) != load_le<std::uint32_t>(bytes, body.size())) {
        throw FormatError(std::string(subject) + ": CRC32 mismatch");
    }
}

void require_zero(std::span<const Byte> bytes, std::string_view subject) {
    if (std::any_of(bytes.begin(), bytes.end(), [](Byte byte) { return byte != Byte{}; })) {
        throw FormatError(std::string(subject) + ": reserved bytes must be zero");
    }
}

namespace {

constexpr auto crc_table() {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t index = 0; index < table.size(); ++index) {
        auto entry = index;
        for (unsigned bit = 0; bit < 8; ++bit) {
            entry = (entry >> 1) ^ ((entry & 1u) != 0 ? 0xedb88320u : 0u);
        }
        table[index] = entry;
    }
    return table;
}

constexpr auto crc_lookup = crc_table();

} // namespace

void Crc32::append(std::span<const Byte> bytes) {
    for (auto byte : bytes) {
        const auto index = (state_ ^ std::to_integer<std::uint32_t>(byte)) & 0xffu;
        state_ = crc_lookup[index] ^ (state_ >> 8);
    }
}

std::uint32_t Crc32::of(std::span<const Byte> bytes) {
    Crc32 crc;
    crc.append(bytes);
    return crc.finish();
}

struct Sha256::State {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context{
        EVP_MD_CTX_new(), EVP_MD_CTX_free};
    bool finished = false;
};

Sha256::Sha256() : state_(std::make_unique<State>()) {
    if (!state_->context || EVP_DigestInit_ex(state_->context.get(), EVP_sha256(), nullptr) != 1) {
        throw std::runtime_error("could not initialize SHA-256");
    }
}

Sha256::~Sha256() = default;

void Sha256::append(std::span<const Byte> bytes) {
    if (state_->finished || EVP_DigestUpdate(state_->context.get(), bytes.data(), bytes.size()) != 1) {
        throw std::runtime_error("could not update SHA-256");
    }
}

void Sha256::append(std::string_view text) {
    append(std::as_bytes(std::span(text.data(), text.size())));
}

Digest Sha256::finish() {
    Digest digest{};
    unsigned size = 0;
    if (state_->finished ||
        EVP_DigestFinal_ex(state_->context.get(), reinterpret_cast<unsigned char*>(digest.data()),
                           &size) != 1 || size != digest.size()) {
        throw std::runtime_error("could not finalize SHA-256");
    }
    state_->finished = true;
    return digest;
}

Digest sha256(std::string_view text) {
    Sha256 hash;
    hash.append(text);
    return hash.finish();
}

Digest extend_digest(const Digest& previous, std::span<const Byte> bytes) {
    Sha256 hash;
    hash.append(previous);
    hash.append(bytes);
    return hash.finish();
}

} // namespace wk
