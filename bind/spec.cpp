#include "bind/spec.hpp"
#include "spill/io.hpp"

#include <algorithm>
#include <charconv>
#include <sstream>
#include <unordered_set>
#include <utility>

namespace wk {
namespace {

std::string_view trim(std::string_view value) {
    constexpr std::string_view whitespace = " \t\r";
    const auto first = value.find_first_not_of(whitespace);
    if (first == std::string_view::npos) {
        return {};
    }
    return value.substr(first, value.find_last_not_of(whitespace) - first + 1);
}

class Tokens {
public:
    Tokens(std::string_view source, char delimiter) : source_(source), delimiter_(delimiter) {}

    std::optional<std::string_view> next() {
        if (!source_) {
            return std::nullopt;
        }
        auto token = *source_;
        auto pos = token.find(delimiter_);
        if (pos == token.npos) {
            source_.reset();
            return trim(token);
        }
        source_ = token.substr(pos + 1);
        return trim(token.substr(0, pos));
    }

private:
    std::optional<std::string_view> source_;
    char delimiter_;
};

[[noreturn]] void bad(std::string message) {
    throw std::invalid_argument("window specification: " + std::move(message));
}

std::uint64_t unsigned_number(std::string_view text) {
    std::uint64_t value = 0;
    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), value);
    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) {
        bad("expected a nonnegative integer offset");
    }
    return value;
}

FrameBound parse_endpoint(std::string_view text) {
    if (text == "unbounded_preceding") {
        return {BoundKind::unbounded_preceding};
    }
    if (text == "unbounded_following") {
        return {BoundKind::unbounded_following};
    }
    if (text == "current") {
        return {BoundKind::current};
    }
    constexpr std::string_view preceding = "preceding:";
    constexpr std::string_view following = "following:";
    if (text.starts_with(preceding)) {
        return {BoundKind::preceding, unsigned_number(text.substr(preceding.size()))};
    }
    if (text.starts_with(following)) {
        return {BoundKind::following, unsigned_number(text.substr(following.size()))};
    }
    bad("invalid endpoint " + std::string(text));
}

std::string endpoint_text(FrameBound end) {
    switch (end.kind) {
    case BoundKind::unbounded_preceding: return "unbounded_preceding";
    case BoundKind::preceding: return "preceding:" + std::to_string(end.offset);
    case BoundKind::current: return "current";
    case BoundKind::following: return "following:" + std::to_string(end.offset);
    case BoundKind::unbounded_following: return "unbounded_following";
    }
    throw std::logic_error("unknown frame endpoint");
}

FrameSpec parse_frame(std::string_view value) {
    Tokens tokens(value, ',');
    const auto unit = tokens.next();
    const auto start = tokens.next();
    const auto end = tokens.next();
    if (!unit || !start || !end || tokens.next() || (*unit != "rows" && *unit != "range")) {
        bad("frame takes rows|range,start,end");
    }
    return {*unit == "rows" ? FrameUnit::rows : FrameUnit::range,
            parse_endpoint(*start), parse_endpoint(*end)};
}

Function parse_function(std::string_view name) {
    constexpr Function functions[]{Function::sum, Function::count, Function::count_all,
                                    Function::row_number, Function::rank, Function::dense_rank,
                                    Function::lag};
    for (const auto function : functions) {
        if (name == function_name(function)) {
            return function;
        }
    }
    bad("unknown window function " + std::string(name));
}

bool takes_source(Function function) {
    return function == Function::sum || function == Function::count || function == Function::lag;
}

bool parse_lag_nulls(std::string_view text, LagNulls& policy) {
    if (text == "ignore" || text == "ignore_nulls") {
        policy = LagNulls::ignore;
        return true;
    }
    if (text == "respect" || text == "respect_nulls") {
        policy = LagNulls::respect;
        return true;
    }
    return false;
}

FunctionSpec parse_call(std::string_view value) {
    Tokens tokens(value, ':');
    auto name = tokens.next();
    if (!name) {
        bad("empty window function");
    }
    auto function = parse_function(*name);
    auto source = takes_source(function) ? tokens.next() : std::optional<std::string_view>{""};
    auto alias = tokens.next();
    if (!source || !alias || !is_identifier(*alias) ||
        (takes_source(function) && !is_identifier(*source))) {
        bad("invalid arguments for " + std::string(*name));
    }
    FunctionSpec call{function, std::string(*source), std::string(*alias)};
    if (function != Function::lag) {
        if (tokens.next()) {
            bad("invalid arguments for " + std::string(*name));
        }
        return call;
    }
    // LAG takes the source and output name, then the required navigation offset and
    // an optional NULL policy. The policy may appear before or after the offset.
    bool have_offset = false;
    bool have_nulls = false;
    while (const auto token = tokens.next()) {
        LagNulls policy{};
        if (parse_lag_nulls(*token, policy)) {
            if (have_nulls) {
                bad("duplicate NULL policy for " + std::string(*alias));
            }
            call.lag_nulls = policy;
            have_nulls = true;
        } else {
            if (have_offset) {
                bad("duplicate offset for " + std::string(*alias));
            }
            call.offset = unsigned_number(*token);
            have_offset = true;
        }
    }
    if (!have_offset) {
        bad("lag requires a navigation offset");
    }
    return call;
}

void normalize(FrameBound& bound) {
    switch (bound.kind) {
    case BoundKind::preceding:
    case BoundKind::following:
        if (bound.offset == 0) {
            bound.kind = BoundKind::current;
        }
        break;
    case BoundKind::unbounded_preceding:
    case BoundKind::current:
    case BoundKind::unbounded_following:
        if (bound.offset != 0) {
            bad("offset supplied for a non-offset endpoint");
        }
        break;
    default:
        bad("invalid endpoint kind");
    }
}

void validate_frame(FrameSpec& frame) {
    if (frame.unit != FrameUnit::rows && frame.unit != FrameUnit::range) {
        bad("invalid frame unit");
    }
    normalize(frame.start);
    normalize(frame.end);
    if (frame.start.kind == BoundKind::unbounded_following ||
        frame.end.kind == BoundKind::unbounded_preceding ||
        (frame.start.kind != BoundKind::unbounded_preceding &&
         frame.end.kind != BoundKind::unbounded_following &&
         relative_offset(frame.start) > relative_offset(frame.end))) {
        bad("illegal or reversed frame endpoints");
    }
}

std::uint16_t lookup(const Schema& schema, std::string_view name) {
    for (std::size_t slot = 0; slot < schema.size(); ++slot) {
        if (schema[slot].name == name) {
            return static_cast<std::uint16_t>(slot);
        }
    }
    bad("column does not exist: " + std::string(name));
}

std::uint16_t scan_slot(BoundWindow& bound, std::uint16_t physical) {
    const auto found = std::find(bound.scan_slots.begin(), bound.scan_slots.end(), physical);
    if (found != bound.scan_slots.end()) {
        return static_cast<std::uint16_t>(found - bound.scan_slots.begin());
    }
    const auto slot = static_cast<std::uint16_t>(bound.scan_slots.size());
    bound.scan_slots.push_back(physical);
    return slot;
}

Schema receipt_schema(const Schema& schema, const BoundWindow& bound) {
    return {
        {"partition_key", ColumnType::int64, schema[bound.partition_physical].nullable},
        {"order_key", ColumnType::int64, schema[bound.order_physical].nullable},
        {"row_ordinal", ColumnType::uint64, false},
        {"partition_ordinal", ColumnType::uint64, false},
        {"frame_begin", ColumnType::uint64, false},
        {"frame_end", ColumnType::uint64, false},
        {"peer_begin", ColumnType::uint64, false},
        {"peer_end", ColumnType::uint64, false}
    };
}

} // namespace

std::string_view type_name(ColumnType type) {
    switch (type) {
    case ColumnType::int64: return "int64";
    case ColumnType::uint64: return "uint64";
    case ColumnType::int128: return "int128";
    }
    throw std::logic_error("unknown column type");
}

std::string_view function_name(Function function) {
    switch (function) {
    case Function::sum: return "sum";
    case Function::count: return "count";
    case Function::count_all: return "count_all";
    case Function::row_number: return "row_number";
    case Function::rank: return "rank";
    case Function::dense_rank: return "dense_rank";
    case Function::lag: return "lag";
    }
    throw std::invalid_argument("unknown bound function");
}

std::string_view lag_nulls_name(LagNulls policy) {
    switch (policy) {
    case LagNulls::respect: return "respect";
    case LagNulls::ignore: return "ignore";
    }
    throw std::invalid_argument("unknown LAG NULL policy");
}

Wide relative_offset(const FrameBound& bound) {
    switch (bound.kind) {
    case BoundKind::preceding: return -static_cast<Wide>(bound.offset);
    case BoundKind::current: return 0;
    case BoundKind::following: return static_cast<Wide>(bound.offset);
    default: throw std::logic_error("unbounded endpoints have no finite offset");
    }
}

WindowSpec parse_spec(std::string_view text) {
    if (text.size() > max_spec_bytes) {
        bad("text exceeds the v1 size limit");
    }
    WindowSpec spec;
    std::unordered_set<std::string_view> seen;
    Tokens lines(text, '\n');
    while (const auto token = lines.next()) {
        auto line = *token;
        if (line.empty() || line.starts_with('#')) {
            continue;
        }
        const auto equals = line.find('=');
        if (equals == line.npos) {
            bad("expected key=value");
        }
        auto key = trim(line.substr(0, equals));
        auto value = trim(line.substr(equals + 1));
        if (!seen.insert(key).second) {
            bad("duplicate key " + std::string(key));
        }
        if (key == "partition") {
            spec.partition = value;
        } else if (key == "order") {
            spec.order = value;
        } else if (key == "direction" && (value == "asc" || value == "desc")) {
            spec.direction = value == "asc" ? Direction::ascending : Direction::descending;
        } else if (key == "nulls" && (value == "first" || value == "last")) {
            spec.nulls = value == "first" ? NullOrder::first : NullOrder::last;
        } else if (key == "frame") {
            spec.frame = parse_frame(value);
        } else if (key == "project") {
            if (!value.empty()) {
                Tokens entries(value, ',');
                while (auto project = entries.next()) {
                    if (!is_identifier(*project) || spec.project.size() == max_columns) {
                        bad("invalid projection column or too many columns");
                    }
                    spec.project.emplace_back(*project);
                }
            }
        } else if (key == "functions") {
            Tokens entries(value, ',');
            while (auto function = entries.next()) {
                if (spec.functions.size() == max_calls) {
                    bad("too many functions");
                }
                spec.functions.push_back(parse_call(*function));
            }
        } else {
            bad("unknown key or value: " + std::string(key));
        }
    }
    if (!seen.contains("partition") || !seen.contains("order") || !seen.contains("frame") ||
        !seen.contains("functions") || !is_identifier(spec.partition) || !is_identifier(spec.order)) {
        bad("partition, order, frame and functions are required");
    }
    return spec;
}

WindowSpec read_spec(const fs::path& path) {
    File file(path, File::Mode::read);
    auto bytes = file.size();
    if (bytes > max_spec_bytes) {
        bad("text exceeds the v1 size limit");
    }
    std::string contents(as_size(bytes), '\0');
    file.read_exact(0, std::as_writable_bytes(std::span(contents)));
    return parse_spec(contents);
}

BoundWindow bind_window(const Schema& schema, WindowSpec spec) {
    validate_input_schema(schema);
    validate_frame(spec.frame);
    if (spec.functions.empty() || spec.functions.size() > max_calls || spec.project.size() > max_columns) {
        bad("a window needs 1 to 64 functions and at most 64 projected columns");
    }
    if ((spec.direction != Direction::ascending && spec.direction != Direction::descending) ||
        (spec.nulls != NullOrder::first && spec.nulls != NullOrder::last)) {
        bad("invalid sort direction or NULL placement");
    }
    BoundWindow bound{};
    bound.spec = std::move(spec);
    bound.input_schema = schema;
    bound.partition_physical = lookup(schema, bound.spec.partition);
    bound.order_physical = lookup(schema, bound.spec.order);
    bound.partition_slot = scan_slot(bound, bound.partition_physical);
    bound.order_slot = scan_slot(bound, bound.order_physical);
    bound.output_schema = receipt_schema(schema, bound);

    std::unordered_set<std::string> names;
    for (const auto& field : bound.output_schema) {
        names.insert(field.name);
    }
    for (const auto& name : bound.spec.project) {
        if (!names.insert(name).second) {
            bad("duplicate output name " + name);
        }
        const auto physical = lookup(schema, name);
        bound.project_slots.push_back(scan_slot(bound, physical));
        bound.output_schema.push_back(schema[physical]);
    }
    for (const auto& call : bound.spec.functions) {
        (void)function_name(call.function);
        if (!is_identifier(call.alias) || !names.insert(call.alias).second) {
            bad("invalid or duplicate output name " + call.alias);
        }
        std::uint16_t slot = 0;
        if (takes_source(call.function)) {
            slot = scan_slot(bound, lookup(schema, call.source));
        } else if (!call.source.empty()) {
            bad("unexpected source column for " + call.alias);
        }
        const bool sum = call.function == Function::sum;
        const bool lag = call.function == Function::lag;
        bound.calls.push_back({call.function, slot, call.alias, call.offset, call.lag_nulls});
        if (lag) {
            // LAG returns the source value or NULL when navigation falls off the
            // partition start, so the output is always nullable int64.
            bound.output_schema.push_back({call.alias, ColumnType::int64, true});
        } else {
            bound.output_schema.push_back({call.alias, sum ? ColumnType::int128 : ColumnType::uint64,
                                           sum});
        }
    }
    bound.digest = sha256(encode_bound_spec(bound));
    std::ostringstream comparator;
    comparator << "WK.order.1:" << bound.partition_slot << ':' << bound.order_slot << ':'
               << static_cast<unsigned>(bound.spec.direction) << ':'
               << static_cast<unsigned>(bound.spec.nulls);
    bound.comparator = sha256(comparator.str());
    return bound;
}

std::string encode_bound_spec(const BoundWindow& bound) {
    const auto& spec = bound.spec;
    std::ostringstream out;
    out << "WKB1\nschema=";
    const char* separator = "";
    for (const auto& field : bound.input_schema) {
        out << separator << field.name << ':' << (field.nullable ? "nullable" : "required");
        separator = ",";
    }
    out << "\npartition=" << spec.partition << "\norder=" << spec.order
        << "\ndirection=" << (spec.direction == Direction::ascending ? "asc" : "desc") << '\n';
    if (spec.nulls == NullOrder::first) {
        out << "nulls=first\n";
    }
    out << "frame=" << (spec.frame.unit == FrameUnit::rows ? "rows" : "range") << ','
        << endpoint_text(spec.frame.start) << ',' << endpoint_text(spec.frame.end) << "\nproject=";
    separator = "";
    for (const auto& field : spec.project) {
        out << separator << field;
        separator = ",";
    }
    out << "\nfunctions=";
    separator = "";
    for (const auto& call : spec.functions) {
        out << separator << function_name(call.function) << ':';
        if (takes_source(call.function)) {
            out << call.source << ':';
        }
        out << call.alias;
        if (call.function == Function::lag) {
            out << ':' << call.offset;
            if (call.lag_nulls == LagNulls::ignore) {
                out << ':' << lag_nulls_name(call.lag_nulls);
            }
        }
        separator = ",";
    }
    out << '\n';
    return out.str();
}

BoundWindow decode_bound_spec(std::string_view text) {
    constexpr std::string_view header = "WKB1\nschema=";
    if (!text.starts_with(header) || text.size() > max_spec_bytes) {
        throw FormatError("invalid WKB1 bound specification");
    }
    text.remove_prefix(header.size());
    auto line_end = text.find('\n');
    if (line_end == text.npos) {
        throw FormatError("incomplete WKB1 schema");
    }
    Tokens tokens(text.substr(0, line_end), ',');
    Schema schema;
    while (auto column = tokens.next()) {
        Tokens fields(*column, ':');
        const auto name = fields.next();
        const auto validity = fields.next();
        if (!name || !validity || fields.next() ||
            (*validity != "nullable" && *validity != "required") || schema.size() == max_columns) {
            throw FormatError("invalid WKB1 input column");
        }
        schema.push_back({std::string(*name), ColumnType::int64, *validity == "nullable"});
    }
    return bind_window(schema, parse_spec(text.substr(line_end + 1)));
}

} // namespace wk
