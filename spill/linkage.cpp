#include "spill/linkage.hpp"

namespace wk {
namespace {

constexpr std::uint32_t linkage_bytes = 320;
constexpr std::size_t slot_limit = max_columns;
const CommonHeader v1{tag("WKL1"), linkage_bytes};

std::array<Byte, linkage_bytes> encode_linkage(const OrderLinkage& linkage) {
    if (linkage.scan_slots.empty() || linkage.scan_slots.size() > slot_limit ||
        linkage.page_rows == 0 || linkage.page_rows > max_page_rows) {
        throw std::logic_error("invalid order linkage dimensions");
    }
    std::array<Byte, linkage_bytes> bytes{};
    put_common(bytes, v1);
    put_digest(bytes, 16, linkage.identity.input);
    put_digest(bytes, 48, linkage.identity.spec);
    put_digest(bytes, 80, linkage.identity.comparator);
    put_digest(bytes, 112, linkage.order_digest);
    put_digest(bytes, 144, linkage.catalog_digest);
    put_le(bytes, 176, linkage.page_rows);
    put_le<std::uint32_t>(bytes, 180, static_cast<std::uint32_t>(linkage.scan_slots.size()));
    for (std::size_t index = 0; index < linkage.scan_slots.size(); ++index) {
        put_le<std::uint16_t>(bytes, 184 + index * 2, linkage.scan_slots[index]);
    }
    require_zero(std::span(bytes).subspan(312, 4), "WKL1 linkage");
    seal_crc(bytes);
    return bytes;
}

OrderLinkage decode_linkage(std::span<const Byte> bytes) {
    check_common(bytes, v1);
    require_crc(bytes, "WKL1 linkage");
    require_zero(bytes.subspan(312, 4), "WKL1 linkage");
    OrderLinkage linkage;
    linkage.identity = {get_digest(bytes, 16), get_digest(bytes, 48), get_digest(bytes, 80)};
    linkage.order_digest = get_digest(bytes, 112);
    linkage.catalog_digest = get_digest(bytes, 144);
    linkage.page_rows = load_le<std::uint32_t>(bytes, 176);
    const auto slots = load_le<std::uint32_t>(bytes, 180);
    if (slots == 0 || slots > slot_limit ||
        linkage.page_rows == 0 || linkage.page_rows > max_page_rows) {
        throw FormatError("invalid WKL1 linkage dimensions");
    }
    linkage.scan_slots.reserve(slots);
    for (std::uint32_t index = 0; index < slots; ++index) {
        linkage.scan_slots.push_back(load_le<std::uint16_t>(bytes, 184 + index * 2));
    }
    // Unused slot records and the reserved tail must be zero.
    require_zero(std::span(bytes).subspan(184 + static_cast<std::size_t>(slots) * 2,
                                          (slot_limit - slots) * 2),
                 "WKL1 linkage");
    return linkage;
}

} // namespace

fs::path linkage_path(const fs::path& root) {
    return root / "link.wkl";
}

bool has_linkage(const fs::path& root) {
    return fs::exists(linkage_path(root));
}

void write_linkage(const fs::path& root, const OrderLinkage& linkage, Metrics& metrics) {
    write_durable(linkage_path(root), encode_linkage(linkage), &metrics);
}

OrderLinkage read_linkage(const fs::path& root, const Hooks* hooks, Metrics& metrics) {
    File file(linkage_path(root), File::Mode::read, hooks, &metrics);
    if (file.size() != linkage_bytes) {
        throw FormatError("WKL1 unexpected linkage size");
    }
    std::array<Byte, linkage_bytes> bytes{};
    file.read_exact(0, bytes);
    return decode_linkage(bytes);
}

} // namespace wk
