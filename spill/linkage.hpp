#pragma once

#include "spill/page.hpp"

namespace wk {

// Durable pointer to the ordered files reused by a derived job. The linked
// WKO1 pages carry the source job identity, while the derived manifest and
// result segments carry the derived specification identity.
struct OrderLinkage {
    JobIdentity identity;
    Digest order_digest{};
    Digest catalog_digest{};
    std::uint32_t page_rows = 0;
    std::vector<std::uint16_t> scan_slots;
};

fs::path linkage_path(const fs::path& root);
bool has_linkage(const fs::path& root);
void write_linkage(const fs::path& root, const OrderLinkage& linkage, Metrics& metrics);
OrderLinkage read_linkage(const fs::path& root, const Hooks* hooks, Metrics& metrics);

} // namespace wk
