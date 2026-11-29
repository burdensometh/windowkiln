#include "execute/parallel.hpp"

#include <algorithm>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

namespace wk {
namespace {

// Deterministic generation: partition 0 is generation 2, partition n is n+2.
// It is independent of evaluation order and retries, so the same partition
// always stages and commits under one fixed name across process restarts.
std::uint64_t generation_of(std::uint64_t ordinal) {
    return checked_add(ordinal, 2);
}

struct Outcome {
    Metrics metrics{};
    Partition partition{};
    std::exception_ptr failure{};
    bool present = false;
};

// Sums the accounting counters produced by one worker into the run totals.
// File-space watermarks are merged with maxima; final reconciliation happens in
// the engine through record_space once every worker file is visible.
void merge_metrics(Metrics& total, const Metrics& local) {
    total.in_memory_rows += local.in_memory_rows;
    total.initial_runs += local.initial_runs;
    total.merge_rounds += local.merge_rounds;
    total.merged_runs += local.merged_runs;
    total.sort_comparisons += local.sort_comparisons;
    total.page_reads += local.page_reads;
    total.index_reads += local.index_reads;
    total.frame_members += local.frame_members;
    total.read_retries += local.read_retries;
    total.bytes_read += local.bytes_read;
    total.bytes_written += local.bytes_written;
    total.peak_temporary_bytes = std::max(total.peak_temporary_bytes, local.peak_temporary_bytes);
}

// One evaluation owns all of its reader and writer state. The only mutable
// objects shared between workers are the allocation account and scheduler locks.
class WorkerContext {
public:
    WorkerContext(const fs::path& job, const Manifest& manifest, const BoundWindow& bound,
                  Budget& memory, const Hooks* hooks)
        : job_(job), bound_(bound), identity_(manifest.identity),
          page_rows_(manifest.page_rows), memory_(memory), hooks_(hooks),
          catalog_(catalog_path(job), manifest.identity, memory, hooks, local_),
          rows_(ordered_path(job), bound, manifest.identity, manifest.page_rows,
                memory, local_, hooks) {}

    // Returns the immutable catalog partition so the coordinator can commit it
    // without opening a second catalog reader that would compete for the budget.
    Partition evaluate(std::uint64_t ordinal) {
        const auto partition = catalog_.at(ordinal);
        PartitionReader reader(rows_, partition);
        const auto generation = generation_of(ordinal);
        evaluate_partition(reader, bound_, identity_,
                           staged_result_path(job_, ordinal, generation),
                           page_rows_, generation, memory_, local_);
        return partition;
    }

    Metrics take_metrics() { return std::move(local_); }

private:
    fs::path job_;
    const BoundWindow& bound_;
    JobIdentity identity_;
    std::uint32_t page_rows_;
    Budget& memory_;
    const Hooks* hooks_;
    Metrics local_;
    CatalogReader catalog_;
    OrderedReader rows_;
};

class Scheduler {
public:
    Scheduler(const fs::path& job, Manifest& manifest, const BoundWindow& bound,
              std::uint32_t width, Budget& memory, Metrics& metrics, const Hooks* hooks)
        : job_(job), manifest_(manifest), bound_(bound), width_(width),
          total_(manifest.partitions - manifest.committed), memory_(memory),
          metrics_(metrics), hooks_(hooks), next_(manifest.committed),
          head_(manifest.committed),
          finished_(as_size(manifest.partitions)) {}

    void run() {
        if (total_ == 0) {
            return;
        }
        // The pool never exceeds the budget width, but spawning more threads
        // than there are pending partitions wastes resources, and an unbounded
        // count can exhaust the process thread limit on generous budgets.
        const auto hardware = std::max(1u, std::thread::hardware_concurrency());
        const auto pool = std::min({width_, static_cast<std::uint32_t>(total_),
                                    static_cast<std::uint32_t>(hardware)});
        // Report the width that was actually admitted, not the budget ceiling.
        metrics_.evaluation_parallelism = pool;
        std::vector<std::thread> threads;
        threads.reserve(pool);
        try {
            for (std::uint32_t index = 0; index < pool; ++index) {
                threads.emplace_back([this] { worker_loop(); });
            }
            coordinator_loop();
        } catch (...) {
            signal_stop();
            join_all(threads);
            throw;
        }
        join_all(threads);
        if (failure_) {
            std::rethrow_exception(failure_);
        }
    }

private:
    void signal_stop() {
        {
            std::lock_guard guard(lock_);
            stop_ = true;
        }
        wake_.notify_all();
    }

    void join_all(std::vector<std::thread>& threads) {
        for (auto& thread : threads) {
            if (thread.joinable()) {
                thread.join();
            }
        }
    }

    void fail(std::exception_ptr error) {
        if (!error) {
            return;
        }
        {
            std::lock_guard guard(lock_);
            if (!failure_) {
                failure_ = error;
            }
            stop_ = true;
        }
        wake_.notify_all();
    }

    // Workers pull ordinals in order, admit only width_ evaluations at once, and
    // park each finished partition in its fixed completion slot.
    void worker_loop() {
        try {
            WorkerContext context(job_, manifest_, bound_, memory_, hooks_);
            for (;;) {
                std::uint64_t ordinal = 0;
                {
                    std::unique_lock guard(lock_);
                    // The pool itself has width_ threads, so at most width_
                    // evaluations can run; admission only needs the next ordinal
                    // and a stop flag, which lets idle workers exit when work
                    // runs out instead of waiting on a slot that never frees.
                    wake_.wait(guard, [&] {
                        return stop_ || complete_ ||
                               next_ < manifest_.partitions;
                    });
                    if (stop_ || complete_ || next_ == manifest_.partitions) {
                        return;
                    }
                    ordinal = next_++;
                    ++active_;
                    ++metrics_.evaluation_admissions;
                    metrics_.peak_active_partitions =
                        std::max<std::uint64_t>(metrics_.peak_active_partitions, active_);
                }
                observe(hooks_, ordinal, generation_of(ordinal), EvaluationStage::begin);
                Partition partition{};
                try {
                    if (hooks_ && hooks_->partition_gate) {
                        hooks_->partition_gate(ordinal);
                    }
                    partition = context.evaluate(ordinal);
                } catch (...) {
                    park(ordinal, std::current_exception(), {}, {});
                    continue;
                }
                observe(hooks_, ordinal, generation_of(ordinal), EvaluationStage::finalize);
                park(ordinal, nullptr, context.take_metrics(), partition);
            }
        } catch (...) {
            // A failure while constructing the per-worker context is fatal:
            // no evaluation started by this thread can complete.
            fail(std::current_exception());
        }
    }

    void park(std::uint64_t ordinal, std::exception_ptr error, Metrics local,
              Partition partition) {
        {
            std::lock_guard guard(lock_);
            auto& slot = finished_[as_size(ordinal)];
            slot = Outcome{std::move(local), partition, error, true};
            --active_;
            ++finished_count_;
            if (error && !failure_) {
                failure_ = error;
                stop_ = true;
            }
        }
        wake_.notify_all();
    }

    // The coordinator is the only thread that mutates the manifest and journal.
    // It waits for the head partition specifically, so out-of-order completion
    // never makes a later partition visible before its predecessors.
    void coordinator_loop() {
        while (head_ < manifest_.partitions) {
            Outcome outcome;
            {
                std::unique_lock guard(lock_);
                wake_.wait(guard, [&] {
                    return stop_ || finished_[as_size(head_)].present;
                });
                if (stop_) {
                    // Workers may still be evaluating; park until every launched
                    // evaluation has reported, then surface the first failure.
                    wake_.wait(guard, [&] {
                        return finished_count_ == (next_ - manifest_.committed);
                    });
                    return;
                }
                outcome = std::move(finished_[as_size(head_)]);
                finished_[as_size(head_)].present = false;
            }
            if (outcome.failure) {
                fail(outcome.failure);
                return;
            }
            merge_metrics(metrics_, outcome.metrics);
            commit_partition(job_, manifest_, outcome.partition,
                             static_cast<std::uint32_t>(bound_.output_schema.size()),
                             metrics_, hooks_);
            observe(hooks_, head_, generation_of(head_), EvaluationStage::commit);
            {
                std::lock_guard guard(lock_);
                ++head_;
            }
            wake_.notify_all();
        }
        // All partitions are committed; release any worker that has not yet
        // parked in wait() and every worker still blocked there.
        {
            std::lock_guard guard(lock_);
            complete_ = true;
        }
        wake_.notify_all();
    }

    const fs::path job_;
    Manifest& manifest_;
    const BoundWindow& bound_;
    std::uint32_t width_;
    std::uint64_t total_;
    Budget& memory_;
    Metrics& metrics_;
    const Hooks* hooks_;

    std::mutex lock_;
    std::condition_variable wake_;
    std::uint64_t next_ = 0;
    std::uint64_t head_ = 0;
    std::uint64_t active_ = 0;
    std::uint64_t finished_count_ = 0;
    bool stop_ = false;
    bool complete_ = false;
    std::exception_ptr failure_;
    std::vector<Outcome> finished_;
};

} // namespace

std::uint32_t parallel_width(const SortPlan& plan, std::size_t memory_bytes,
                             std::uint32_t requested) {
    if (requested == 1) {
        return 1;
    }
    // Each concurrent evaluation keeps one ordered reader page, one result
    // page, the catalog window and its frame scratch resident. evaluate_bytes
    // is the measured working set of exactly that footprint (including the
    // fixed workspace reserve), so the division is a safe admission bound.
    const auto per_evaluation = std::max<std::size_t>(plan.evaluate_bytes, 1);
    auto width = static_cast<std::uint32_t>(memory_bytes / per_evaluation);
    width = std::max(width, 1u);
    if (requested != 0) {
        width = std::min(width, requested);
    }
    return width;
}

void evaluate_pending(const fs::path& job, Manifest& manifest, const BoundWindow& bound,
                      const SortPlan& plan, std::uint32_t width, Budget& memory,
                      Metrics& metrics, const Hooks* hooks) {
    (void)plan;
    Scheduler scheduler(job, manifest, bound, width, memory, metrics, hooks);
    scheduler.run();
}

} // namespace wk
