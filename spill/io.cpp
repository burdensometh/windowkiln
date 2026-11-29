#include "spill/io.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <fcntl.h>
#include <sstream>
#include <system_error>
#include <sys/file.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <utility>

namespace wk {
namespace {

[[noreturn]] void fail(const fs::path& path, std::string_view operation) {
    const auto cause = errno;
    throw std::system_error(cause, std::generic_category(),
                            std::string(operation) + " " + path.string());
}

off_t offset_for(std::uint64_t offset) {
    if (offset > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
        throw FormatError("file offset exceeds POSIX range");
    }
    return static_cast<off_t>(offset);
}

void sync_fd(int fd, const fs::path& path) {
    for (;;) {
        if (::fsync(fd) == 0) {
            return;
        }
        if (errno != EINTR) {
            fail(path, "fsync");
        }
    }
}

} // namespace

Budget::Budget(std::size_t limit) : limit_(limit) {}

std::size_t Budget::available() const {
    std::lock_guard guard(lock_);
    return limit_ - used_;
}

std::size_t Budget::peak() const {
    std::lock_guard guard(lock_);
    return peak_;
}

void* Budget::do_allocate(std::size_t bytes, std::size_t alignment) {
    void* pointer = nullptr;
    {
        std::lock_guard guard(lock_);
        if (bytes > limit_ - used_) {
            throw BudgetError("memory budget exhausted: requested " + std::to_string(bytes) +
                              " bytes, available " + std::to_string(limit_ - used_));
        }
        used_ += bytes;
        peak_ = std::max(peak_, used_);
    }
    try {
        pointer = std::pmr::new_delete_resource()->allocate(bytes, alignment);
    } catch (...) {
        std::lock_guard guard(lock_);
        used_ -= bytes;
        throw;
    }
    return pointer;
}

void Budget::do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) {
    std::pmr::new_delete_resource()->deallocate(ptr, bytes, alignment);
    std::lock_guard guard(lock_);
    used_ -= bytes;
}

bool Budget::do_is_equal(const std::pmr::memory_resource& other) const noexcept {
    return this == &other;
}

std::string metrics_json(const Metrics& m) {
    std::ostringstream out;
    out << "{\"in_memory_rows\":" << m.in_memory_rows
        << ",\"initial_runs\":" << m.initial_runs
        << ",\"merge_rounds\":" << m.merge_rounds
        << ",\"merged_runs\":" << m.merged_runs
        << ",\"sort_comparisons\":" << m.sort_comparisons
        << ",\"page_reads\":" << m.page_reads
        << ",\"index_reads\":" << m.index_reads
        << ",\"frame_members\":" << m.frame_members
        << ",\"read_retries\":" << m.read_retries
        << ",\"bytes_read\":" << m.bytes_read
        << ",\"bytes_written\":" << m.bytes_written
        << ",\"temporary_bytes\":" << m.temporary_bytes
        << ",\"peak_temporary_bytes\":" << m.peak_temporary_bytes
        << ",\"order_ns\":" << m.order_ns
        << ",\"evaluate_ns\":" << m.evaluate_ns
        << ",\"verify_ns\":" << m.verify_ns
        << ",\"peak_active_partitions\":" << m.peak_active_partitions
        << ",\"evaluation_parallelism\":" << m.evaluation_parallelism
        << ",\"evaluation_admissions\":" << m.evaluation_admissions
        << ",\"peak_memory_bytes\":" << m.peak_memory_bytes << '}';
    return out.str();
}

File::File(fs::path path, Mode mode, const Hooks* hooks, Metrics* metrics)
    : path_(std::move(path)), fd_(-1), hooks_(hooks), metrics_(metrics) {
    int flags = O_CLOEXEC;
    switch (mode) {
    case Mode::read: flags |= O_RDONLY; break;
    case Mode::create: flags |= O_RDWR | O_CREAT | O_EXCL; break;
    case Mode::update: flags |= O_RDWR | O_CREAT; break;
    }
    do {
        fd_ = ::open(path_.c_str(), flags, 0600);
    } while (fd_ < 0 && errno == EINTR);
    if (fd_ < 0) {
        fail(path_, "open");
    }
}

File::~File() {
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

File::File(File&& other) noexcept
    : path_(std::move(other.path_)), fd_(std::exchange(other.fd_, -1)),
      hooks_(other.hooks_), metrics_(other.metrics_) {}

File& File::operator=(File&& other) noexcept {
    if (this != &other) {
        if (fd_ >= 0) {
            ::close(fd_);
        }
        path_ = std::move(other.path_);
        fd_ = std::exchange(other.fd_, -1);
        hooks_ = other.hooks_;
        metrics_ = other.metrics_;
    }
    return *this;
}

void File::read_exact(std::uint64_t offset, std::span<Byte> bytes) const {
    while (!bytes.empty()) {
        const auto pos = offset_for(offset);
        auto request = std::min(bytes.size(),
                                static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        if (hooks_ && hooks_->read) {
            const auto directive = hooks_->read({path_, offset, request});
            if (directive.interrupt) {
                if (metrics_) {
                    ++metrics_->read_retries;
                }
                continue;
            }
            request = std::min(request, directive.max_bytes);
        }
        const auto count = ::pread(fd_, bytes.data(), request, pos);
        if (count < 0) {
            if (errno != EINTR) {
                fail(path_, "pread");
            }
            if (metrics_) {
                ++metrics_->read_retries;
            }
            continue;
        }
        if (count == 0) {
            throw FormatError(path_.string() + ": short read at offset " +
                              std::to_string(offset) + ", needed " +
                              std::to_string(bytes.size()) + " more bytes");
        }
        const auto received = static_cast<std::size_t>(count);
        if (metrics_) {
            metrics_->bytes_read += received;
            metrics_->read_retries += received != bytes.size();
        }
        offset = checked_add(offset, received);
        bytes = bytes.subspan(received);
    }
}

void File::write_exact(std::uint64_t offset, std::span<const Byte> bytes) {
    while (!bytes.empty()) {
        const auto request = std::min(bytes.size(),
                                      static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        const auto count = ::pwrite(fd_, bytes.data(), request, offset_for(offset));
        if (count < 0 && errno == EINTR) {
            continue;
        }
        if (count < 0) {
            fail(path_, "pwrite");
        }
        if (count == 0) {
            throw std::runtime_error(path_.string() + ": write made no progress");
        }
        const auto written = static_cast<std::size_t>(count);
        if (metrics_) {
            metrics_->bytes_written += written;
        }
        offset = checked_add(offset, written);
        bytes = bytes.subspan(written);
    }
}

std::uint64_t File::size() const {
    struct stat details {};
    if (::fstat(fd_, &details) != 0) {
        fail(path_, "fstat");
    }
    if (!S_ISREG(details.st_mode) || details.st_size < 0) {
        throw FormatError(path_.string() + ": expected a regular file");
    }
    return static_cast<std::uint64_t>(details.st_size);
}

void File::truncate(std::uint64_t length) {
    if (::ftruncate(fd_, offset_for(length)) != 0) {
        fail(path_, "ftruncate");
    }
}

void File::sync() {
    sync_fd(fd_, path_);
}

void File::lock(bool exclusive) {
    while (::flock(fd_, exclusive ? LOCK_EX : LOCK_SH) != 0) {
        if (errno != EINTR) {
            fail(path_, "flock");
        }
    }
}

void sync_directory(const fs::path& directory) {
    auto base = directory.empty() ? fs::path(".") : directory;
    const auto fd = ::open(base.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0) {
        fail(base, "open directory");
    }
    try {
        sync_fd(fd, base);
    } catch (...) {
        ::close(fd);
        throw;
    }
    ::close(fd);
}

void replace_file(const fs::path& staged, const fs::path& target) {
    if (staged.parent_path() != target.parent_path()) {
        throw std::logic_error("atomic replacement requires paths in the same directory");
    }
    fs::rename(staged, target);
    sync_directory(target.parent_path());
}

Digest hash_file(const File& file) {
    const auto length = file.size();
    std::array<Byte, 4096> buffer{};
    Sha256 digest;
    for (std::uint64_t offset = 0; offset < length;) {
        auto chunk = std::span(buffer).first(as_size(std::min<std::uint64_t>(length - offset,
                                                                           buffer.size())));
        file.read_exact(offset, chunk);
        digest.append(chunk);
        offset += chunk.size();
    }
    return digest.finish();
}

void write_durable(const fs::path& path, std::span<const Byte> bytes, Metrics* metrics) {
    File file(path, File::Mode::create, nullptr, metrics);
    file.write_exact(0, bytes);
    add_temporary(metrics, bytes.size());
    file.sync();
}

void fire(const Hooks* hooks, Event event, const fs::path& path,
          std::uint64_t ordinal, std::uint64_t generation) {
    if (hooks && hooks->event) {
        hooks->event({event, path, ordinal, generation});
    }
}

void observe(const Hooks* hooks, std::uint64_t ordinal, std::uint64_t generation,
             EvaluationStage stage) {
    if (hooks && hooks->observe) {
        const auto now = std::chrono::steady_clock::now().time_since_epoch();
        hooks->observe({ordinal, generation, stage,
                        static_cast<std::uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(now).count()),
                        static_cast<std::uint64_t>(
                            std::hash<std::thread::id>{}(std::this_thread::get_id()))});
    }
}

namespace {

// Readers can inspect while the writer retires scratch runs. Count the files
// observed during the walk and tolerate only entries that disappear meanwhile.
std::uint64_t directory_bytes(const fs::path& path, bool root) {
    std::error_code error;
    fs::directory_iterator current(path, error);
    if (error) {
        if (!root && error == std::errc::no_such_file_or_directory) {
            return 0;
        }
        throw fs::filesystem_error("list job storage", path, error);
    }
    std::uint64_t total = 0;
    for (const fs::directory_iterator end; current != end; ++current) {
        const auto& entry = *current;
        const auto type = entry.symlink_status(error).type();
        if (error == std::errc::no_such_file_or_directory) {
            continue;
        }
        if (error) {
            throw fs::filesystem_error("inspect job storage", entry.path(), error);
        }
        if (type == fs::file_type::directory) {
            total = checked_add(total, directory_bytes(entry.path(), false));
        } else if (type == fs::file_type::regular) {
            const auto bytes = entry.file_size(error);
            if (error == std::errc::no_such_file_or_directory) {
                continue;
            }
            if (error) {
                throw fs::filesystem_error("read job storage extent", entry.path(), error);
            }
            total = checked_add(total, bytes);
        }
    }
    return total;
}

} // namespace

void record_space(const fs::path& root, Metrics& metrics) {
    metrics.temporary_bytes = directory_bytes(root, true);
    metrics.peak_temporary_bytes = std::max(metrics.peak_temporary_bytes, metrics.temporary_bytes);
}

void add_temporary(Metrics* metrics, std::uint64_t bytes) {
    if (metrics) {
        metrics->temporary_bytes = checked_add(metrics->temporary_bytes, bytes);
        metrics->peak_temporary_bytes = std::max(metrics->peak_temporary_bytes,
                                                 metrics->temporary_bytes);
    }
}

void remove_temporary(Metrics* metrics, std::uint64_t bytes) {
    if (metrics) {
        metrics->temporary_bytes -= bytes;
    }
}

void erase_file(const fs::path& path, Metrics* metrics) {
    if (fs::exists(path)) {
        const auto size = fs::file_size(path);
        if (fs::remove(path)) {
            remove_temporary(metrics, size);
        }
    }
}

} // namespace wk
