#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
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
        uint64_t pending{0};  // Includes reservations and in-flight callbacks.
        uint64_t contended{0};
        uint64_t full{0};
        uint64_t stopped{0};
    };
    using Sink = std::function<void(Event&&)>;

    AsyncAccessRecorder(Config config, Sink sink);
    ~AsyncAccessRecorder();
    AsyncAccessRecorder(const AsyncAccessRecorder&) = delete;
    AsyncAccessRecorder& operator=(const AsyncAccessRecorder&) = delete;

    // Bounded attempts, no waiting for the consumer. Each accepted event owns
    // a ticket in its object's shard, including duplicates in the same batch.
    bool TryRecord(Event event);
    size_t TryRecordBatch(std::vector<Event>&& events);
    // Test/admin barrier. Stop producers first; never call from the sink.
    bool WaitIdle(std::chrono::milliseconds timeout);
    // Call after producers stop. Drains accepted events before returning.
    void Stop();
    Stats Snapshot() const;

   private:
    struct Slot {
        std::atomic<bool> ready{false};
        Event event;
    };
    struct Shard {
        explicit Shard(size_t capacity) : slots(capacity) {}
        std::vector<Slot> slots;
        // Producers reserve tail tickets. Only the consumer advances head.
        alignas(64) std::atomic<uint64_t> tail{0};
        alignas(64) std::atomic<uint64_t> head{0};
        alignas(64) std::atomic<uint64_t> contended{0};
        std::atomic<uint64_t> full{0}, stopped{0};
    };
    size_t TryPublish(Event& event);
    void MaybeWake(size_t depth);
    bool HasReadyEvent() const;
    void Run();

    Config config_;
    Sink sink_;
    std::vector<std::unique_ptr<Shard>> shards_;
    std::atomic<bool> stopping_{false};
    size_t wake_threshold_{1};
    // Zero while running. Only one producer needs to wake a parked worker.
    alignas(64) std::atomic<size_t> wake_after_{0};
    alignas(64) std::atomic<uint64_t> processed_{0}, failed_{0};
    std::mutex wake_mutex_;
    std::condition_variable wake_;
    std::condition_variable idle_;
    std::thread worker_;
};

}  // namespace mooncake::io_pattern
