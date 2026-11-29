#include "spill/job.hpp"

#include "bind/spec.hpp"
#include "sort/order.hpp"

#include <cerrno>
#include <system_error>
#include <unistd.h>

namespace wk {
namespace {

constexpr std::uint32_t manifest_bytes = 320;
constexpr std::size_t record_bytes = 80;
const CommonHeader v1{tag("WKM1"), manifest_bytes};

fs::path journal_path(const fs::path& root) {
    return root / "prefix.wkj";
}

fs::path segment_directory(const fs::path& root) {
    return root / "segments";
}

fs::path bound_path(const fs::path& root) {
    return root / "bound.wkb";
}

fs::path staged_manifest_path(const fs::path& root) {
    return root / "manifest.wkm.stage";
}

std::array<Byte, manifest_bytes> encode_manifest(const Manifest& manifest) {
    std::array<Byte, manifest_bytes> bytes{};
    put_common(bytes, v1);
    put_digest(bytes, 16, manifest.identity.input);
    put_digest(bytes, 48, manifest.identity.spec);
    put_digest(bytes, 80, manifest.identity.comparator);
    put_digest(bytes, 112, manifest.order_digest);
    put_digest(bytes, 144, manifest.catalog_digest);
    put_digest(bytes, 176, manifest.prefix_digest);
    put_le(bytes, 208, static_cast<std::uint32_t>(manifest.phase));
    put_le(bytes, 212, manifest.page_rows);
    put_le(bytes, 216, manifest.generation);
    put_le(bytes, 224, manifest.input_rows);
    put_le(bytes, 232, manifest.input_bytes);
    put_le(bytes, 240, manifest.partitions);
    put_le(bytes, 248, manifest.committed);
    put_le(bytes, 256, manifest.committed_rows);
    put_le(bytes, 264, manifest.initial_runs);
    put_le(bytes, 272, manifest.merge_rounds);
    put_le(bytes, 280, manifest.merged_runs);
    put_le(bytes, 288, manifest.comparisons);
    put_le(bytes, 304, manifest.in_memory_rows);
    seal_crc(bytes);
    return bytes;
}

Manifest decode_manifest(std::span<const Byte> bytes) {
    check_common(bytes, v1);
    require_crc(bytes, "WKM1 manifest");
    require_zero(bytes.subspan(296, 8), "WKM1 manifest");
    require_zero(bytes.subspan(312, 4), "WKM1 manifest");
    Manifest found;
    found.identity = {get_digest(bytes, 16), get_digest(bytes, 48), get_digest(bytes, 80)};
    found.order_digest = get_digest(bytes, 112);
    found.catalog_digest = get_digest(bytes, 144);
    found.prefix_digest = get_digest(bytes, 176);
    found.phase = static_cast<Phase>(load_le<std::uint32_t>(bytes, 208));
    found.page_rows = load_le<std::uint32_t>(bytes, 212);
    found.generation = load_le<std::uint64_t>(bytes, 216);
    found.input_rows = load_le<std::uint64_t>(bytes, 224);
    found.input_bytes = load_le<std::uint64_t>(bytes, 232);
    found.partitions = load_le<std::uint64_t>(bytes, 240);
    found.committed = load_le<std::uint64_t>(bytes, 248);
    found.committed_rows = load_le<std::uint64_t>(bytes, 256);
    found.initial_runs = load_le<std::uint64_t>(bytes, 264);
    found.merge_rounds = load_le<std::uint64_t>(bytes, 272);
    found.merged_runs = load_le<std::uint64_t>(bytes, 280);
    found.comparisons = load_le<std::uint64_t>(bytes, 288);
    found.in_memory_rows = load_le<std::uint64_t>(bytes, 304);

    if (found.page_rows == 0 || found.page_rows > max_page_rows ||
        found.committed > found.partitions || found.partitions > found.input_rows ||
        found.committed_rows > found.input_rows ||
        (found.committed == 0 && (found.prefix_digest != Digest{} || found.committed_rows != 0))) {
        throw FormatError("WKM1 invalid dimensions or committed prefix");
    }
    switch (found.phase) {
    case Phase::preparing:
        if (found.generation || found.partitions || found.committed || found.initial_runs ||
            found.merge_rounds || found.merged_runs || found.comparisons ||
            found.in_memory_rows ||
            found.order_digest != Digest{} || found.catalog_digest != Digest{}) {
            throw FormatError("preparing WKM1 includes published order data");
        }
        break;
    case Phase::ordered:
    case Phase::complete: {
        const bool complete = found.phase == Phase::complete;
        if (found.generation != checked_add(found.committed, 1) ||
            complete != (found.committed == found.partitions) ||
            complete != (found.committed_rows == found.input_rows) ||
            found.order_digest == Digest{} || found.catalog_digest == Digest{}) {
            throw FormatError("WKM1 phase, generation and prefix disagree");
        }
        if (found.in_memory_rows != 0 &&
            (found.in_memory_rows != found.input_rows || found.initial_runs || found.merge_rounds)) {
            throw FormatError("WKM1 resident order metrics disagree with published rows");
        }
        break;
    }
    default:
        throw FormatError("invalid WKM1 phase");
    }
    return found;
}

std::array<Byte, record_bytes> encode_record(const CommittedPartition& entry) {
    std::array<Byte, record_bytes> bytes{};
    put_le(bytes, 0, entry.ordinal);
    put_le(bytes, 8, entry.first_row);
    put_le(bytes, 16, entry.rows);
    put_le(bytes, 24, entry.generation);
    put_digest(bytes, 32, entry.digest);
    seal_crc(bytes);
    return bytes;
}

CommittedPartition decode_record(std::span<const Byte> bytes) {
    require_crc(bytes, "WKM1 prefix record");
    require_zero(bytes.subspan(64, 12), "WKM1 prefix record");
    return {load_le<std::uint64_t>(bytes, 0), load_le<std::uint64_t>(bytes, 8),
            load_le<std::uint64_t>(bytes, 16), load_le<std::uint64_t>(bytes, 24),
            get_digest(bytes, 32)};
}

void replace_manifest(const fs::path& root, const Manifest& manifest, Metrics& metrics) {
    const auto stage = staged_manifest_path(root);
    const auto path = manifest_path(root);
    const auto prior = fs::exists(path) ? fs::file_size(path) : 0;
    write_durable(stage, encode_manifest(manifest), &metrics);
    replace_file(stage, path);
    remove_temporary(&metrics, prior);
}

void copy_order_file(const fs::path& source, const fs::path& target, Metrics& metrics) {
    File input(source, File::Mode::read, nullptr, &metrics);
    File output(target, File::Mode::create, nullptr, &metrics);
    std::array<Byte, 4096> buffer{};
    const auto length = input.size();
    for (std::uint64_t offset = 0; offset < length;) {
        const auto count = std::min<std::uint64_t>(length - offset, buffer.size());
        auto chunk = std::span(buffer).first(as_size(count));
        input.read_exact(offset, chunk);
        output.write_exact(offset, chunk);
        offset += count;
    }
    output.sync();
}

void link_order_file(const fs::path& source, const fs::path& target, const Digest& expected,
                     Metrics& metrics) {
    // Reusing the sealed WKO1 inode preserves the published order without
    // rescanning rows. A cross-device link falls back to a verified byte copy.
    if (::link(source.c_str(), target.c_str()) != 0) {
        if (errno != EXDEV) {
            throw std::system_error(errno, std::generic_category(),
                                    "link ordered file " + source.string());
        }
        copy_order_file(source, target, metrics);
    }
    File linked(target, File::Mode::read, nullptr, &metrics);
    if (hash_file(linked) != expected) {
        throw FormatError("derived ordered file SHA-256 differs from the source job");
    }
}

void erase_sort_workspace(const fs::path& root, Metrics& metrics) {
    const auto runs = sort_directory(root);
    if (fs::is_directory(runs)) {
        for (const auto& entry : fs::directory_iterator(runs)) {
            if (!entry.is_regular_file()) {
                throw FormatError("unexpected nested entry in run workspace");
            }
            erase_file(entry.path(), &metrics);
        }
        fs::remove(runs);
    }
    for (const auto& path : {ordered_path(root), catalog_path(root)}) {
        erase_file(path, &metrics);
        erase_file(path.string() + ".index-stage", &metrics);
    }
}

} // namespace

std::string_view phase_name(Phase phase) {
    switch (phase) {
    case Phase::preparing: return "PREPARING";
    case Phase::ordered: return "ORDERED";
    case Phase::complete: return "COMPLETE";
    }
    throw std::logic_error("invalid manifest phase");
}

fs::path manifest_path(const fs::path& root) {
    return root / "manifest.wkm";
}

fs::path result_path(const fs::path& root, std::uint64_t ordinal, std::uint64_t generation) {
    return segment_directory(root) /
           ("part-" + std::to_string(ordinal) + "-g" + std::to_string(generation) + ".wkout");
}

fs::path staged_result_path(const fs::path& root, std::uint64_t ordinal, std::uint64_t generation) {
    return result_path(root, ordinal, generation).string() + ".stage";
}

File lock_job_writer(const fs::path& root, bool create) {
    if (create) {
        if (fs::create_directory(root)) {
            sync_directory(root.parent_path());
        }
    } else if (!fs::is_directory(root) || !fs::exists(root / ".lock")) {
        throw FormatError("resume requires an initialized WindowKiln job");
    }
    File lock(root / ".lock", File::Mode::update);
    lock.lock(true);
    return lock;
}

Manifest create_job(const fs::path& root, const BoundWindow& bound, const JobIdentity& identity,
                     std::uint64_t input_bytes, std::uint64_t input_rows, std::uint32_t page_rows,
                     Metrics& metrics) {
    if (fs::exists(manifest_path(root))) {
        throw std::invalid_argument("job already exists; use resume");
    }
    for (const auto& entry : fs::directory_iterator(root)) {
        const auto name = entry.path().filename();
        if (name != ".lock" && name != "bound.wkb" && name != "segments" &&
            name != "prefix.wkj" && name != "manifest.wkm.stage") {
            throw std::invalid_argument("job directory contains files from another workflow");
        }
    }
    if (fs::is_directory(segment_directory(root)) && !fs::is_empty(segment_directory(root))) {
        throw std::invalid_argument("uninitialized job contains output segments");
    }
    record_space(root, metrics);
    erase_file(bound_path(root), &metrics);
    erase_file(journal_path(root), &metrics);
    erase_file(staged_manifest_path(root), &metrics);
    fs::create_directory(segment_directory(root));
    const auto text = encode_bound_spec(bound);
    write_durable(bound_path(root), std::as_bytes(std::span(text)), &metrics);
    File journal(journal_path(root), File::Mode::create, nullptr, &metrics);
    journal.sync();
    sync_directory(root);

    Manifest manifest;
    manifest.identity = identity;
    manifest.page_rows = page_rows;
    manifest.input_bytes = input_bytes;
    manifest.input_rows = input_rows;
    replace_manifest(root, manifest, metrics);
    return manifest;
}

Manifest create_derived_job(const fs::path& root, const fs::path& source_root,
                            const BoundWindow& bound, const JobIdentity& identity,
                            const Manifest& source, const OrderLinkage& linkage,
                            std::uint32_t page_rows, Metrics& metrics) {
    if (fs::exists(manifest_path(root))) {
        throw std::invalid_argument("job already exists; use resume");
    }
    for (const auto& entry : fs::directory_iterator(root)) {
        const auto name = entry.path().filename();
        if (name != ".lock" && name != "bound.wkb" && name != "segments" &&
            name != "prefix.wkj" && name != "manifest.wkm.stage" &&
            name != "link.wkl" && name != "rows.wko" && name != "partitions.wko") {
            throw std::invalid_argument("job directory contains files from another workflow");
        }
    }
    if (fs::is_directory(segment_directory(root)) && !fs::is_empty(segment_directory(root))) {
        throw std::invalid_argument("uninitialized job contains output segments");
    }
    if (source.phase == Phase::preparing ||
        source.identity.input != linkage.identity.input ||
        source.order_digest != linkage.order_digest ||
        source.catalog_digest != linkage.catalog_digest) {
        throw FormatError("ordered linkage does not match the published source job");
    }
    erase_file(bound_path(root), &metrics);
    erase_file(journal_path(root), &metrics);
    erase_file(staged_manifest_path(root), &metrics);
    erase_file(linkage_path(root), &metrics);
    erase_file(ordered_path(root), &metrics);
    erase_file(catalog_path(root), &metrics);
    fs::create_directory(segment_directory(root));

    // Reuse the source order inodes (or a verified copy) before any derived
    // publication, so a failed reuse leaves no visible derived progress.
    link_order_file(ordered_path(source_root), ordered_path(root), linkage.order_digest, metrics);
    link_order_file(catalog_path(source_root), catalog_path(root), linkage.catalog_digest,
                    metrics);
    sync_directory(root);

    const auto text = encode_bound_spec(bound);
    write_durable(bound_path(root), std::as_bytes(std::span(text)), &metrics);
    File journal(journal_path(root), File::Mode::create, nullptr, &metrics);
    journal.sync();
    write_linkage(root, linkage, metrics);
    sync_directory(root);
    // The linked WKO1 pages count toward the derived job's logical on-disk
    // footprint even though their inodes are shared with the source job.
    record_space(root, metrics);

    Manifest manifest;
    manifest.identity = identity;
    manifest.order_digest = linkage.order_digest;
    manifest.catalog_digest = linkage.catalog_digest;
    manifest.page_rows = page_rows;
    manifest.input_bytes = source.input_bytes;
    manifest.input_rows = source.input_rows;
    manifest.partitions = source.partitions;
    manifest.phase = source.partitions == 0 ? Phase::complete : Phase::ordered;
    manifest.generation = 1;
    replace_manifest(root, manifest, metrics);
    return manifest;
}

Manifest open_manifest(const fs::path& root, const Hooks* hooks, Metrics& metrics) {
    File file(manifest_path(root), File::Mode::read, hooks, &metrics);
    if (file.size() != manifest_bytes) {
        throw FormatError("WKM1 unexpected manifest size");
    }
    std::array<Byte, manifest_bytes> bytes{};
    file.read_exact(0, bytes);
    return decode_manifest(bytes);
}

BoundWindow read_job_spec(const fs::path& root, const Manifest& manifest,
                           const Hooks* hooks, Metrics& metrics) {
    File file(bound_path(root), File::Mode::read, hooks, &metrics);
    const auto size = file.size();
    if (size > max_spec_bytes) {
        throw FormatError("WKB1 bound specification exceeds the v1 size limit");
    }
    std::string bytes(as_size(size), '\0');
    file.read_exact(0, std::as_writable_bytes(std::span(bytes)));
    auto bound = decode_bound_spec(bytes);
    if (bound.digest != manifest.identity.spec || bound.comparator != manifest.identity.comparator) {
        throw FormatError("job's bound specification or comparator identity mismatch");
    }
    return bound;
}

void discard_unpublished(const fs::path& root, const Manifest& manifest, Metrics& metrics) {
    erase_file(staged_manifest_path(root), &metrics);
    if (manifest.phase == Phase::preparing) {
        erase_sort_workspace(root, metrics);
    }
    if (manifest.phase == Phase::ordered) {
        const auto generation = checked_add(manifest.generation, 1);
        const auto stage = staged_result_path(root, manifest.committed, generation);
        erase_file(stage, &metrics);
        erase_file(stage.string() + ".index-stage", &metrics);
        erase_file(result_path(root, manifest.committed, generation), &metrics);
        sync_directory(segment_directory(root));
    }
    File journal(journal_path(root), File::Mode::update, nullptr, &metrics);
    const auto bytes = checked_mul(manifest.committed, record_bytes);
    const auto old = journal.size();
    if (old < bytes) {
        throw FormatError("committed prefix journal is truncated");
    }
    if (old > bytes) {
        journal.truncate(bytes);
        journal.sync();
        remove_temporary(&metrics, old - bytes);
    }
    sync_directory(root);
}

void publish_order(const fs::path& root, Manifest& manifest, const OrderedFiles& files,
                   Metrics& metrics) {
    if (manifest.phase != Phase::preparing || files.rows != manifest.input_rows ||
        files.rows_path != ordered_path(root) || files.catalog_path != catalog_path(root) ||
        (files.rows == 0) != (files.partitions == 0)) {
        throw std::logic_error("invalid ordered publication");
    }
    auto next = manifest;
    next.phase = files.partitions == 0 ? Phase::complete : Phase::ordered;
    next.generation = 1;
    next.partitions = files.partitions;
    next.order_digest = files.rows_digest;
    next.catalog_digest = files.catalog_digest;
    next.initial_runs = metrics.initial_runs;
    next.merge_rounds = metrics.merge_rounds;
    next.merged_runs = metrics.merged_runs;
    next.comparisons = metrics.sort_comparisons;
    next.in_memory_rows = metrics.in_memory_rows;
    replace_manifest(root, next, metrics);
    manifest = next;
}

void commit_partition(const fs::path& root, Manifest& manifest, const Partition& partition,
                      std::uint32_t columns, Metrics& metrics, const Hooks* hooks) {
    if (manifest.phase != Phase::ordered || partition.ordinal != manifest.committed ||
        partition.first_row != manifest.committed_rows || partition.rows == 0) {
        throw std::logic_error("attempt to commit a non-prefix partition");
    }
    const auto generation = checked_add(manifest.generation, 1);
    const auto stage = staged_result_path(root, partition.ordinal, generation);
    fire(hooks, Event::output_synced, stage, partition.ordinal, generation);
    PageReader page(stage, PageRole::result, manifest.identity, hooks, &metrics);
    require_descriptor(page.descriptor(), partition.ordinal, generation, columns);
    if (page.descriptor().rows != partition.rows || page.descriptor().rows_per_page != manifest.page_rows) {
        throw FormatError("result segment page plan or row count differs from the partition");
    }
    const auto bytes = encode_record({partition.ordinal, partition.first_row, partition.rows,
                                      generation, page.digest()});
    const auto target = result_path(root, partition.ordinal, generation);
    if (fs::exists(target)) {
        throw FormatError("unreferenced result file was not cleared before commit");
    }
    replace_file(stage, target);

    File journal(journal_path(root), File::Mode::update, nullptr, &metrics);
    const auto offset = checked_mul(partition.ordinal, record_bytes);
    if (journal.size() != offset) {
        throw FormatError("prefix journal contains an unexpected suffix");
    }
    journal.write_exact(offset, bytes);
    add_temporary(&metrics, bytes.size());
    journal.sync();
    fire(hooks, Event::prefix_synced, journal_path(root), partition.ordinal, generation);

    auto next = manifest;
    next.prefix_digest = extend_digest(manifest.prefix_digest, bytes);
    next.committed = checked_add(next.committed, 1);
    next.committed_rows = checked_add(next.committed_rows, partition.rows);
    next.generation = generation;
    if (next.committed == next.partitions) {
        next.phase = Phase::complete;
    }
    replace_manifest(root, next, metrics);
    manifest = next;
    fire(hooks, Event::manifest_synced, manifest_path(root), partition.ordinal, generation);
}

CommittedReader::CommittedReader(const fs::path& root, const Manifest& manifest,
                                 const Hooks* hooks, Metrics& metrics)
    : journal_(journal_path(root), File::Mode::read, hooks, &metrics), manifest_(manifest) {
    if (journal_.size() < checked_mul(manifest_.committed, record_bytes)) {
        throw FormatError("committed prefix journal is truncated");
    }
}

std::array<Byte, record_bytes> CommittedReader::record(std::uint64_t ordinal) const {
    if (ordinal >= manifest_.committed) {
        throw std::out_of_range("partition is outside the committed snapshot prefix");
    }
    std::array<Byte, record_bytes> bytes{};
    journal_.read_exact(checked_mul(ordinal, bytes.size()), bytes);
    return bytes;
}

CommittedPartition CommittedReader::at(std::uint64_t ordinal) const {
    return decode_record(record(ordinal));
}

void CommittedReader::verify(CatalogReader& catalog) const {
    Digest digest{};
    std::uint64_t rows = 0;
    for (std::uint64_t ordinal = 0; ordinal < manifest_.committed; ++ordinal) {
        const auto bytes = record(ordinal);
        const auto entry = decode_record(bytes);
        const auto partition = catalog.at(ordinal);
        if (entry.ordinal != ordinal || entry.generation != checked_add(ordinal, 2) ||
            entry.rows != partition.rows || entry.first_row != partition.first_row ||
            entry.first_row != rows) {
            throw FormatError("prefix journal record differs from the ordered partition directory");
        }
        rows = checked_add(rows, entry.rows);
        digest = extend_digest(digest, bytes);
    }
    if (rows != manifest_.committed_rows || digest != manifest_.prefix_digest) {
        throw FormatError("published prefix rows or SHA-256 mismatch");
    }
}

CommittedReader open_committed(const fs::path& root, const Manifest& manifest,
                               const Hooks* hooks, Metrics& metrics) {
    return CommittedReader(root, manifest, hooks, metrics);
}

} // namespace wk
