#include "io_pattern/async_access_recorder.h"

#include <algorithm>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace mooncake::io_pattern {

AsyncAccessRecorder::AsyncAccessRecorder(Config config, Sink sink)
    : config_(config), sink_(std::move(sink)) {
    if (!sink_ || config_.capacity == 0 || config_.shards == 0 ||
        config_.batch_size == 0) {
        throw std::invalid_argument(
            "invalid async access recorder configuration");
    }
    config_.shards = std::min(config_.shards, config_.capacity);
    config_.batch_size = std::min(config_.batch_size, config_.capacity);
    wake_threshold_ = std::min(
        {size_t{32}, config_.batch_size, config_.capacity / config_.shards});
    for (size_t i = 0; i < config_.shards; ++i) {
        shards_.push_back(std::make_unique<Shard>(
            config_.capacity / config_.shards +
            (i < config_.capacity % config_.shards ? 1 : 0)));
    }
    worker_ = std::thread(&AsyncAccessRecorder::Run, this);
}

AsyncAccessRecorder::~AsyncAccessRecorder() { Stop(); }

bool AsyncAccessRecorder::TryRecord(Event event) {
    const auto depth = TryPublish(event);
    if (depth != 0) MaybeWake(depth);
    return depth != 0;
}

size_t AsyncAccessRecorder::TryRecordBatch(std::vector<Event>&& events) {
    size_t accepted = 0;
    size_t published = 0;
    size_t max_depth = 0;
    for (auto& event : events) {
        const auto depth = TryPublish(event);
        if (!depth) continue;
        ++accepted;
        max_depth = std::max(max_depth, depth);
        // Large RPCs can exceed the entire ring. Wake in chunks rather than
        // waiting for the end of the request or notifying for every key.
        if (++published == wake_threshold_) {
            MaybeWake(published);
            published = 0;
            max_depth = 0;
        }
    }
    if (max_depth != 0) MaybeWake(max_depth);
    return accepted;
}

// Return the approximate shard depth after publication, or zero on rejection.
size_t AsyncAccessRecorder::TryPublish(Event& event) {
    auto& shard =
        *shards_[ObjectRefHash{}(event.access.object) % shards_.size()];
    if (stopping_.load(std::memory_order_acquire)) {
        shard.stopped.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }
    const auto capacity = shard.slots.size();
    auto ticket = shard.tail.load(std::memory_order_relaxed);
    // Never wait on a preempted producer. A successful reservation must
    // publish without throwing, or it would leave a permanent hole in FIFO.
    static_assert(std::is_nothrow_move_assignable_v<Event>);
    constexpr unsigned kMaxAttempts = 8;
    for (unsigned attempt = 0; attempt < kMaxAttempts; ++attempt) {
        const auto head = shard.head.load(std::memory_order_acquire);
        if (ticket < head) {
            ticket = shard.tail.load(std::memory_order_relaxed);
            continue;
        }
        if (ticket - head >= capacity) {
            shard.full.fetch_add(1, std::memory_order_relaxed);
            return 0;
        }
        if (!shard.tail.compare_exchange_strong(ticket, ticket + 1,
                                                std::memory_order_relaxed))
            continue;
        auto& slot = shard.slots[ticket % capacity];
        slot.event = std::move(event);
        slot.ready.store(true, std::memory_order_release);
        return static_cast<size_t>(ticket - head + 1);
    }
    shard.contended.fetch_add(1, std::memory_order_relaxed);
    return 0;
}

void AsyncAccessRecorder::MaybeWake(size_t depth) {
    auto threshold = wake_after_.load(std::memory_order_relaxed);
    if (threshold && depth >= threshold &&
        wake_after_.compare_exchange_strong(threshold, 0,
                                            std::memory_order_relaxed))
        wake_.notify_one();
}

bool AsyncAccessRecorder::HasReadyEvent() const {
    for (const auto& shard : shards_) {
        const auto head = shard->head.load(std::memory_order_relaxed);
        if (shard->slots[head % shard->slots.size()].ready.load(
                std::memory_order_acquire))
            return true;
    }
    return false;
}

bool AsyncAccessRecorder::WaitIdle(std::chrono::milliseconds timeout) {
    std::unique_lock lock(wake_mutex_);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    // Producers have stopped. A final partial batch must not have to reach
    // the coalescing threshold or wait for the next timer tick.
    wake_.notify_one();
    return idle_.wait_until(lock, deadline,
                            [this] { return Snapshot().pending == 0; });
}

void AsyncAccessRecorder::Stop() {
    {
        std::lock_guard lock(wake_mutex_);
        stopping_.store(true, std::memory_order_release);
    }
    wake_.notify_all();
    if (worker_.joinable()) worker_.join();
}

AsyncAccessRecorder::Stats AsyncAccessRecorder::Snapshot() const {
    // Read completions first. Each completion happens after reservation and
    // publication, so the subsequent tail sum includes every completed ticket.
    Stats stats;
    stats.processed = processed_.load(std::memory_order_acquire);
    stats.failed = failed_.load(std::memory_order_acquire);
    for (const auto& shard : shards_) {
        stats.accepted += shard->tail.load(std::memory_order_relaxed);
        stats.contended += shard->contended.load(std::memory_order_relaxed);
        stats.full += shard->full.load(std::memory_order_relaxed);
        stats.stopped += shard->stopped.load(std::memory_order_relaxed);
    }
    stats.dropped = stats.contended + stats.full + stats.stopped;
    stats.pending = stats.accepted - stats.processed - stats.failed;
    return stats;
}

void AsyncAccessRecorder::Run() {
    std::vector<Event> batch;
    batch.reserve(config_.batch_size);
    size_t next_shard = 0;
    uint64_t processed = 0, failed = 0;
    bool cold = true;
    while (true) {
        // Stop is called after producer shutdown. Always do a final scan
        // after observing it, including publications racing the prior scan.
        const bool stopping = stopping_.load(std::memory_order_acquire);
        batch.clear();
        for (size_t n = 0;
             n < shards_.size() && batch.size() < config_.batch_size; ++n) {
            auto& shard = *shards_[next_shard];
            next_shard = (next_shard + 1) % shards_.size();
            const auto first = shard.head.load(std::memory_order_relaxed);
            auto head = first;
            while (batch.size() < config_.batch_size) {
                auto& slot = shard.slots[head % shard.slots.size()];
                // A producer can publish a later ticket first. Don't skip
                // the gap or spin on it. Other shards can still make progress.
                if (!slot.ready.load(std::memory_order_acquire)) break;
                batch.push_back(std::move(slot.event));
                slot.ready.store(false, std::memory_order_relaxed);
                ++head;
            }
            // Release storage only after all moves from these slots finish.
            if (head != first)
                shard.head.store(head, std::memory_order_release);
        }
        if (batch.empty()) {
            std::unique_lock lock(wake_mutex_);
            idle_.notify_all();
            if (stopping) return;
            wake_after_.store(cold ? 1 : wake_threshold_,
                              std::memory_order_relaxed);
            // Arm before checking the front slots again. A bounded wait also
            // covers a notify racing the transition into sleep. Producers
            // never take wake_mutex_ or access a consumer-owned batch.
            wake_.wait_for(
                lock, std::chrono::milliseconds(cold ? 10 : 1), [this] {
                    return stopping_.load(std::memory_order_acquire) ||
                           HasReadyEvent();
                });
            wake_after_.store(0, std::memory_order_relaxed);
            cold = true;
            continue;
        }
        cold = false;
        for (auto& event : batch) {
            try {
                sink_(std::move(event));
                processed_.store(++processed, std::memory_order_release);
            } catch (...) {
                // An advisory statistics failure must not terminate Master.
                failed_.store(++failed, std::memory_order_release);
            }
        }
    }
}

}  // namespace mooncake::io_pattern
