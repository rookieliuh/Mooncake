#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include "io_pattern/types.h"

namespace mooncake::io_pattern {

struct AccessObservation {
    AccessRecord access;
    uint64_t epoch{0};
    bool admission{false};
};

// Only advisory access observations belong here. Replica changes, leases and
// ownership changes must continue through their authoritative synchronous path.
class AsyncAccessRecorder final {
   public:
    struct Config {
        size_t capacity{4096};  // Total ring slots, not capacity per shard.
        size_t shards{16};
        size_t batch_size{256};
    };
    using Event = AccessObservation;
    struct Stats {
        uint64_t accepted{0};
        uint64_t processed{0};
        uint64_t dropped{0};
        uint64_t failed{0};
        uint64_t pending{0};  // Includes callbacks currently in flight.
    };
    using Sink = std::function<void(Event&&)>;

    AsyncAccessRecorder(Config config, Sink sink);
    ~AsyncAccessRecorder();
    AsyncAccessRecorder(const AsyncAccessRecorder&) = delete;
    AsyncAccessRecorder& operator=(const AsyncAccessRecorder&) = delete;

    // Never waits for a queue lock or callback. Contention/full/stopped means
    // drop. Slots are preallocated; moving an event does not allocate a node.
    bool TryRecord(Event event);
    // Test/admin barrier. Stop producers first; never call from the sink.
    bool WaitIdle(std::chrono::milliseconds timeout);
    // Call after producers stop. Drains accepted events before returning.
    void Stop();
    Stats Snapshot() const;

   private:
    struct Shard {
        explicit Shard(size_t capacity) : slots(capacity) {}
        std::mutex mutex;
        std::vector<std::optional<Event>> slots;
        size_t head{0};
        size_t size{0};
    };
    void Run();

    Config config_;
    Sink sink_;
    std::vector<std::unique_ptr<Shard>> shards_;
    std::atomic<bool> stopping_{false};
    size_t wake_threshold_{1};
    std::atomic<bool> wake_on_first_{true};
    std::atomic<uint64_t> accepted_{0}, processed_{0}, dropped_{0}, failed_{0};
    std::atomic<uint64_t> pending_{0};
    std::mutex wake_mutex_;
    std::condition_variable wake_;
    std::thread worker_;
};

}  // namespace mooncake::io_pattern
