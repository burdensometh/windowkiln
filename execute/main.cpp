#include "execute/engine.hpp"

#include <charconv>
#include <iostream>
#include <unordered_map>
#include <unistd.h>

namespace {

using namespace wk;
using Options = std::unordered_map<std::string_view, std::string_view>;

constexpr std::string_view help = R"(WindowKiln v1

  wk bind    --input FILE --spec FILE [--select FILE] [--memory-bytes N] [--page-rows N] [--fan-in N] [--batches]
  wk run     --input FILE --spec FILE --job DIR [plan options] [--select FILE] [--stop-after EVENT[:N]]
  wk resume  --input FILE --spec FILE --job DIR [plan options] [--select FILE] [--stop-after EVENT[:N]]
  wk inspect --job DIR [--verify] [--partitions] [--pages] [--memory-bytes N]
  wk inspect --job DIR --run FILE [--pages] [--memory-bytes N]
  wk export  --job DIR --output FILE [--require-complete] [--memory-bytes N]

Events are initial-run, order-files, output, prefix, and manifest. N is the zero-based
run or partition ordinal (the merge round for order-files). A stop exits 86.
The select file holds one line per batch: BATCH:POS[,POS...]. A line with an empty
list selects no rows; a batch without a line selects every row.
Inspect emits one JSON line per requested partition or page before its summary.
)";

[[noreturn]] void usage(std::string_view message) {
    throw std::invalid_argument(std::string(message));
}

bool is_flag(std::string_view option) {
    return option == "--verify" || option == "--partitions" || option == "--pages" ||
           option == "--require-complete" || option == "--batches";
}

bool allowed(std::string_view action, std::string_view option) {
    if (option == "--memory-bytes" || (option == "--job" && action != "bind")) {
        return true;
    }
    if (action == "inspect") {
        return option == "--verify" || option == "--partitions" || option == "--pages" ||
               option == "--run";
    }
    if (action == "export") {
        return option == "--output" || option == "--require-complete";
    }
    return option == "--input" || option == "--spec" || option == "--page-rows" ||
           option == "--fan-in" || option == "--select" ||
           (action != "bind" && option == "--stop-after") ||
           (action == "bind" && option == "--batches");
}

Options parse(int argc, char** argv, std::string_view action) {
    Options result;
    for (int at = 2; at < argc; ++at) {
        const std::string_view option(argv[at]);
        if (!allowed(action, option) || result.contains(option)) {
            usage("unknown or duplicate option " + std::string(option));
        }
        if (is_flag(option)) {
            result.emplace(option, "");
            continue;
        }
        if (++at == argc || std::string_view(argv[at]).starts_with("--")) {
            usage("missing value for " + std::string(option));
        }
        result.emplace(option, argv[at]);
    }
    return result;
}

std::string_view required(Options const& options, std::string_view key) {
    const auto value = options.find(key);
    if (value == options.end() || value->second.empty()) {
        usage("required option " + std::string(key));
    }
    return value->second;
}

template<class T>
T number(std::string_view value) {
    T result{};
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) {
        usage("invalid unsigned integer " + std::string(value));
    }
    return result;
}

RunOptions plan_options(const Options& options) {
    RunOptions plan;
    if (options.contains("--memory-bytes")) {
        plan.memory_bytes = number<std::size_t>(required(options, "--memory-bytes"));
    }
    if (options.contains("--page-rows")) {
        plan.page_rows = number<std::uint32_t>(required(options, "--page-rows"));
    }
    if (options.contains("--fan-in")) {
        plan.fan_in = number<std::uint32_t>(required(options, "--fan-in"));
        if (plan.fan_in == 0) {
            usage("fan-in must be 2..32");
        }
    }
    return plan;
}

Event parse_event(std::string_view name) {
    if (name == "initial-run") {
        return Event::initial_run_synced;
    }
    if (name == "order-files") {
        return Event::order_files_synced;
    }
    if (name == "output") {
        return Event::output_synced;
    }
    if (name == "prefix") {
        return Event::prefix_synced;
    }
    if (name == "manifest") {
        return Event::manifest_synced;
    }
    usage("unknown stop event " + std::string(name));
}

Hooks stop_hook(std::string_view argument) {
    const auto colon = argument.find(':');
    const auto name = argument.substr(0, colon);
    const auto event = parse_event(name);
    const auto ordinal = colon == argument.npos ? 0 : number<std::uint64_t>(argument.substr(colon + 1));
    Hooks hooks;
    hooks.event = [event, ordinal, name](const EventInfo& info) {
        if (info.event == event && info.ordinal == ordinal) {
            std::cerr << "stopped after " << name << " ordinal=" << ordinal
                      << " generation=" << info.generation << " path=" << info.path << '\n';
            ::_exit(86);
        }
    };
    return hooks;
}

void schema_json(const Schema& schema) {
    std::cout << '[';
    const char* separator = "";
    for (const auto& field : schema) {
        std::cout << separator << "{\"name\":\"" << field.name << "\",\"type\":\""
                  << type_name(field.type) << "\",\"nullable\":"
                  << (field.nullable ? "true" : "false") << '}';
        separator = ",";
    }
    std::cout << ']';
}

void manifest_json(const Manifest& m) {
    std::cout << "{\"phase\":\"" << phase_name(m.phase) << "\",\"generation\":" << m.generation
              << ",\"page_rows\":" << m.page_rows << ",\"input_rows\":" << m.input_rows
              << ",\"selected_rows\":" << m.selected_rows
              << ",\"input_bytes\":" << m.input_bytes << ",\"partitions\":" << m.partitions
              << ",\"committed\":" << m.committed << ",\"committed_rows\":" << m.committed_rows
              << ",\"next_partition\":";
    if (m.phase == Phase::complete || m.phase == Phase::preparing) {
        std::cout << "null";
    } else {
        std::cout << m.committed;
    }
    std::cout << ",\"input_sha256\":\"" << hex(m.identity.input)
              << "\",\"spec_sha256\":\"" << hex(m.identity.spec)
              << "\",\"comparator_sha256\":\"" << hex(m.identity.comparator)
              << "\",\"order_sha256\":\"" << hex(m.order_digest)
              << "\",\"catalog_sha256\":\"" << hex(m.catalog_digest)
              << "\",\"prefix_sha256\":\"" << hex(m.prefix_digest)
              << "\",\"initial_runs\":" << m.initial_runs << ",\"merge_rounds\":" << m.merge_rounds
              << ",\"merged_runs\":" << m.merged_runs
              << ",\"in_memory_rows\":" << m.in_memory_rows
              << ",\"sort_comparisons\":" << m.comparisons << '}';
}

void partition_json(const Partition& partition, const std::optional<CommittedPartition>& commit) {
    std::cout << "{\"partition\":" << partition.ordinal << ",\"first_row\":" << partition.first_row
              << ",\"rows\":" << partition.rows << ",\"key\":";
    if (partition.key) {
        std::cout << *partition.key;
    } else {
        std::cout << "null";
    }
    if (commit) {
        const auto name = result_path({}, commit->ordinal, commit->generation).generic_string();
        std::cout << ",\"segment\":\"" << name << "\",\"generation\":" << commit->generation
                  << ",\"sha256\":\"" << hex(commit->digest) << '"';
    } else {
        std::cout << ",\"segment\":null,\"generation\":null,\"sha256\":null";
    }
    std::cout << "}\n";
}

void write_json_string(std::string_view value) {
    constexpr char hex_digits[] = "0123456789abcdef";
    std::cout << '"';
    for (unsigned char ch : value) {
        if (ch == '"' || ch == '\\') {
            std::cout << '\\' << static_cast<char>(ch);
        } else if (ch < 32) {
            std::cout << "\\u00" << hex_digits[ch >> 4] << hex_digits[ch & 15];
        } else {
            std::cout << static_cast<char>(ch);
        }
    }
    std::cout << '"';
}

void page_json(const PageObservation& observation) {
    std::cout << "{\"file\":";
    write_json_string(observation.path.generic_string());
    const auto& index = observation.index;
    std::cout << ",\"role\":\"" << page_role_name(observation.role)
              << "\",\"file_ordinal\":" << observation.file_ordinal
              << ",\"generation\":" << observation.generation
              << ",\"page\":" << observation.page_number << ",\"first_row\":" << index.first_row
              << ",\"rows\":" << index.rows << ",\"file_offset\":" << index.offset
              << ",\"payload_bytes\":" << index.bytes << ",\"crc32\":" << index.crc << "}\n";
}

void audit_json(const PageAudit& summary) {
    std::cout << "{\"files\":" << summary.files << ",\"pages\":" << summary.pages
              << ",\"payload_bytes\":" << summary.payload_bytes
              << ",\"indexed_rows\":" << summary.indexed_rows << '}';
}

void batch_json(const BatchDescriptor& batch) {
    std::cout << "{\"batch\":" << batch.number << ",\"first_row\":" << batch.first
              << ",\"rows\":" << batch.rows << ",\"file_offset\":" << batch.payload_offset
              << ",\"payload_bytes\":" << batch.payload_bytes << "}\n";
}

void plan_json(const SortPlan& plan) {
    std::cout << "{\"page_rows\":" << plan.page_rows << ",\"fan_in\":" << plan.fan_in
              << ",\"minimum_memory_bytes\":" << plan.minimum_bytes
              << ",\"merge_working_set_bytes\":" << plan.merge_bytes
              << ",\"evaluation_working_set_bytes\":" << plan.evaluate_bytes
              << ",\"initial_chunk_rows\":" << plan.initial_chunk_rows
              << ",\"resident_rows\":" << plan.resident_rows << '}';
}

void show_bind(const PreparedWindow& prepared, const RunOptions& options) {
    const auto& bound = prepared.window;
    const auto& input = prepared.input;
    const auto plan = plan_sort(bound, options.page_rows.value_or(default_page_rows),
                                options.memory_bytes, options.fan_in);
    std::cout << "{\"input_sha256\":\"" << hex(input.digest)
              << "\",\"spec_sha256\":\"" << hex(bound.digest)
              << "\",\"comparator_sha256\":\"" << hex(bound.comparator)
              << "\",\"rows\":" << input.rows << ",\"selected_rows\":" << input.selected_rows
              << ",\"batches\":" << input.batches
              << ",\"empty_batches\":" << input.empty_batches
              << ",\"input_bytes\":" << input.bytes
              << ",\"selection_sha256\":";
    if (bound.selection != Digest{}) {
        std::cout << '"' << hex(bound.selection) << '"';
    } else {
        std::cout << "null";
    }
    std::cout << ",\"partition_physical\":" << bound.partition_physical
              << ",\"order_physical\":" << bound.order_physical
              << ",\"direction\":\"" << (bound.spec.direction == Direction::ascending ? "asc" : "desc")
              << "\",\"nulls\":\"" << (bound.spec.nulls == NullOrder::first ? "first" : "last")
              << "\",\"scan_slots\":[";
    const char* separator = "";
    for (const auto slot : bound.scan_slots) {
        std::cout << separator << slot;
        separator = ",";
    }
    std::cout << "],\"plan\":";
    plan_json(plan);
    std::cout << ",\"input_schema\":";
    schema_json(input.schema);
    std::cout << ",\"output_schema\":";
    schema_json(bound.output_schema);
    std::cout << "}\n";
}

SelectionProvider selection_from(const Options& options) {
    if (!options.contains("--select")) {
        return {};
    }
    const fs::path path(required(options, "--select"));
    File file(path, File::Mode::read);
    const auto size = file.size();
    std::string text(as_size(size), '\0');
    file.read_exact(0, std::as_writable_bytes(std::span(text)));
    std::unordered_map<std::uint64_t, SelectionPositions> table;
    std::size_t line_start = 0;
    while (line_start <= text.size()) {
        auto line_end = text.find('\n', line_start);
        if (line_end == std::string::npos) {
            line_end = text.size();
        }
        auto line = std::string_view(text).substr(line_start, line_end - line_start);
        line_start = line_end + 1;
        if (!line.empty() && line.back() == '\r') {
            line.remove_suffix(1);
        }
        const auto hash = line.find('#');
        if (hash != std::string_view::npos) {
            line = line.substr(0, hash);
        }
        const auto colon = line.find(':');
        if (line.find_first_not_of(" \t") == std::string_view::npos) {
            continue;
        }
        if (colon == std::string_view::npos) {
            usage("selection line needs BATCH:POS[,POS...]");
        }
        auto trim = [](std::string_view value) {
            const auto first = value.find_first_not_of(" \t");
            if (first == std::string_view::npos) {
                return std::string_view{};
            }
            const auto last = value.find_last_not_of(" \t");
            return value.substr(first, last - first + 1);
        };
        const auto batch_text = trim(line.substr(0, colon));
        const auto list_text = trim(line.substr(colon + 1));
        std::uint64_t batch = 0;
        const auto parsed = std::from_chars(batch_text.data(), batch_text.data() + batch_text.size(),
                                            batch);
        if (batch_text.empty() || parsed.ec != std::errc{} ||
            parsed.ptr != batch_text.data() + batch_text.size()) {
            usage("invalid batch ordinal in selection file");
        }
        SelectionPositions positions;
        std::size_t at = 0;
        while (at < list_text.size()) {
            auto comma = list_text.find(',', at);
            if (comma == std::string_view::npos) {
                comma = list_text.size();
            }
            const auto token = trim(list_text.substr(at, comma - at));
            at = comma + 1;
            if (token.empty()) {
                continue;
            }
            std::uint32_t position = 0;
            const auto number = std::from_chars(token.data(), token.data() + token.size(), position);
            if (number.ec != std::errc{} || number.ptr != token.data() + token.size()) {
                usage("invalid row position in selection file");
            }
            if (!positions.empty() && position <= positions.back()) {
                usage("selection positions must be strictly increasing");
            }
            positions.push_back(position);
        }
        if (!table.emplace(batch, std::move(positions)).second) {
            usage("duplicate batch ordinal in selection file");
        }
    }
    auto provider = [table = std::move(table)](const BatchDescriptor& batch)
        -> std::optional<SelectionPositions> {
        const auto found = table.find(batch.number);
        if (found == table.end()) {
            return std::nullopt;
        }
        return found->second;
    };
    return provider;
}

void execute(std::string_view action, const Options& options) {
    auto plan = plan_options(options);
    auto selection = selection_from(options);
    if (action == "bind") {
        BatchVisitor visitor;
        if (options.contains("--batches")) {
            visitor = batch_json;
        }
        show_bind(prepare_window(required(options, "--input"),
                                 read_spec(required(options, "--spec")), nullptr, nullptr, visitor,
                                 selection),
                  plan);
        return;
    }
    const fs::path job(required(options, "--job"));
    if (action == "inspect") {
        const bool verify = options.contains("--verify");
        PartitionVisitor visitor;
        PageVisitor pages;
        if (options.contains("--partitions")) {
            visitor = partition_json;
        }
        if (options.contains("--pages")) {
            pages = page_json;
        }
        if (options.contains("--run")) {
            if (visitor || verify) {
                usage("--run has its own verification and can be combined with --pages");
            }
            auto report = inspect_run(job, required(options, "--run"), plan, pages);
            std::cout << "{\"run\":{\"generation\":" << report.run.generation
                      << ",\"ordinal\":" << report.run.ordinal << ",\"rows\":" << report.run.rows
                      << ",\"sha256\":\"" << hex(report.digest) << "\"},\"audit\":";
            audit_json(report.pages);
            std::cout << ",\"metrics\":" << metrics_json(report.metrics) << "}\n";
            return;
        }
        auto report = inspect_job(job, plan, verify, visitor, pages);
        std::cout << "{\"job\":";
        manifest_json(report.manifest);
        if (report.pages) {
            std::cout << ",\"audit\":";
            audit_json(*report.pages);
        }
        std::cout << ",\"verified\":" << (report.verified ? "true" : "false")
                  << ",\"metrics\":" << metrics_json(report.metrics) << "}\n";
        return;
    }
    if (action == "export") {
        auto report = export_committed(job, required(options, "--output"), plan,
                                       options.contains("--require-complete"));
        std::cout << "{\"job\":";
        manifest_json(report.manifest);
        std::cout << ",\"result_sha256\":\"" << hex(report.result_digest) << "\",\"rows\":" << report.rows
                  << ",\"bytes\":" << report.bytes << ",\"metrics\":" << metrics_json(report.metrics)
                  << "}\n";
        return;
    }

    Hooks hooks;
    if (options.contains("--stop-after")) {
        hooks = stop_hook(required(options, "--stop-after"));
        plan.hooks = &hooks;
    }
    plan.selection = std::move(selection);
    auto report = run_or_resume(required(options, "--input"), job, read_spec(required(options, "--spec")),
                                plan, action == "resume");
    std::cout << "{\"job\":";
    manifest_json(report.manifest);
    std::cout << ",\"resume_partition\":" << report.resumed_at << ",\"plan\":";
    plan_json(report.plan);
    std::cout << ",\"metrics\":" << metrics_json(report.metrics) << "}\n";
}

} // namespace

int main(int argc, char** argv) {
    const std::string_view action = argc > 1 ? argv[1] : "--help";
    if (action == "--help" || action == "help") {
        std::cout << help;
        return 0;
    }
    try {
        if (action != "bind" && action != "run" && action != "resume" && action != "inspect" &&
            action != "export") {
            usage("unknown action " + std::string(action));
        }
        execute(action, parse(argc, argv, action));
        return 0;
    } catch (const BudgetError& error) {
        std::cerr << "windowkiln: " << error.what() << '\n';
        return 4;
    } catch (const FormatError& error) {
        std::cerr << "windowkiln: " << error.what() << '\n';
        return 3;
    } catch (const std::invalid_argument& error) {
        std::cerr << "windowkiln: " << error.what() << '\n';
        return 2;
    } catch (const std::exception& error) {
        std::cerr << "windowkiln: " << error.what() << '\n';
        return 5;
    }
}
