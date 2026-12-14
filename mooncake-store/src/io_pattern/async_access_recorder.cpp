#include "io_pattern/async_access_recorder.h"

#include <algorithm>
#include <stdexcept>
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
    auto& shard =
        *shards_[ObjectRefHash{}(event.access.object) % shards_.size()];
    std::unique_lock lock(shard.mutex, std::try_to_lock);
    if (!lock.owns_lock() || stopping_.load(std::memory_order_acquire) ||
        shard.size == shard.slots.size()) {
        dropped_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }
    const size_t tail = (shard.head + shard.size) % shard.slots.size();
    shard.slots[tail].emplace(std::move(event));
    ++shard.size;
    const auto pending = pending_.fetch_add(1, std::memory_order_release) + 1;
    accepted_.fetch_add(1, std::memory_order_relaxed);
    lock.unlock();
    if (pending == wake_threshold_ ||
        (pending == 1 && wake_on_first_.load(std::memory_order_acquire)))
        wake_.notify_one();
    return true;
}

bool AsyncAccessRecorder::WaitIdle(std::chrono::milliseconds timeout) {
    std::unique_lock lock(wake_mutex_);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    // Producers deliberately do not acquire wake_mutex_. A bounded timed wait
    // also covers a notification racing the predicate-to-sleep transition.
    while (pending_.load(std::memory_order_acquire) != 0) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        wake_.wait_until(lock,
                         std::min(deadline, std::chrono::steady_clock::now() +
                                                std::chrono::milliseconds(10)));
    }
    return true;
}

void AsyncAccessRecorder::Stop() {
    stopping_.store(true, std::memory_order_release);
    wake_.notify_all();
    if (worker_.joinable()) worker_.join();
}

AsyncAccessRecorder::Stats AsyncAccessRecorder::Snapshot() const {
    return {.accepted = accepted_.load(std::memory_order_relaxed),
            .processed = processed_.load(std::memory_order_relaxed),
            .dropped = dropped_.load(std::memory_order_relaxed),
            .failed = failed_.load(std::memory_order_relaxed),
            .pending = pending_.load(std::memory_order_acquire)};
}

void AsyncAccessRecorder::Run() {
    std::vector<Event> batch;
    batch.reserve(config_.batch_size);
    size_t next_shard = 0;
    bool cold = true;
    while (true) {
        if (pending_.load(std::memory_order_acquire) == 0) {
            std::unique_lock lock(wake_mutex_);
            wake_on_first_.store(cold, std::memory_order_release);
            wake_.wait_for(
                lock, std::chrono::milliseconds(cold ? 10 : 1), [this, cold] {
                    return stopping_.load(std::memory_order_acquire) ||
                           pending_.load(std::memory_order_acquire) >=
                               (cold ? 1 : wake_threshold_);
                });
            wake_on_first_.store(false, std::memory_order_release);
            const bool stopping = stopping_.load(std::memory_order_acquire);
            if (pending_.load(std::memory_order_acquire) == 0) {
                if (stopping) return;
                cold = true;
                continue;
            }
        }
        cold = false;
        batch.clear();
        for (size_t n = 0;
             n < shards_.size() && batch.size() < config_.batch_size; ++n) {
            auto& shard = *shards_[next_shard];
            next_shard = (next_shard + 1) % shards_.size();
            std::lock_guard lock(shard.mutex);
            while (shard.size != 0 && batch.size() < config_.batch_size) {
                batch.push_back(std::move(*shard.slots[shard.head]));
                shard.slots[shard.head].reset();
                shard.head = (shard.head + 1) % shard.slots.size();
                --shard.size;
            }
        }
        for (auto& event : batch) {
            try {
                sink_(std::move(event));
                processed_.fetch_add(1, std::memory_order_relaxed);
            } catch (...) {
                // An advisory statistics failure must not terminate Master.
                failed_.fetch_add(1, std::memory_order_relaxed);
            }
            pending_.fetch_sub(1, std::memory_order_release);
        }
        if (pending_.load(std::memory_order_acquire) == 0) wake_.notify_all();
    }
}

}  // namespace mooncake::io_pattern
