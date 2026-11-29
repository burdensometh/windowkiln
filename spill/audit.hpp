#pragma once

#include "sort/order.hpp"
#include "spill/job.hpp"

namespace wk {

struct PageObservation {
    fs::path path;
    PageRole role;
    std::uint64_t file_ordinal;
    std::uint64_t generation;
    std::uint64_t page_number;
    PageIndex index;
};

struct PageAudit {
    std::uint64_t files = 0;
    std::uint64_t pages = 0;
    std::uint64_t payload_bytes = 0;
    std::uint64_t indexed_rows = 0;
};

struct RunAudit {
    RunDescriptor run{};
    PageAudit pages;
    Digest digest;
    Metrics metrics;
};

using PageVisitor = std::function<void(const PageObservation&)>;
std::string_view page_role_name(PageRole role);

PageAudit audit_published_pages(const fs::path& root, const Manifest& manifest,
                                const BoundWindow& bound, const JobIdentity* order_identity,
                                std::uint32_t order_page_rows, Budget& memory, Metrics& metrics,
                                const Hooks* hooks, const PageVisitor& visitor);
RunAudit audit_run(const fs::path& path, const Manifest& manifest, const BoundWindow& bound,
                   const JobIdentity* order_identity, std::uint32_t order_page_rows,
                   Budget& memory, const Hooks* hooks, const PageVisitor& visitor);

} // namespace wk
