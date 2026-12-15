#include "io_pattern/runtime.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace mooncake;
using namespace mooncake::io_pattern;
using namespace std::chrono_literals;

#define CHECK(condition)                                        \
    do {                                                        \
        if (!(condition)) throw std::runtime_error(#condition); \
    } while (false)

namespace {
AccessRecord Access(std::string key = "key", std::string tenant = "tenant") {
    return {.object = {TenantId(std::move(tenant)), std::move(key)},
            .block_size = 64,
            .tier = CacheTier::kL1Host,
            .is_hit = true};
}

template <typename F>
void Eventually(F attempt) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!attempt()) {
        CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::yield();
    }
}

void QueueBoundAndDrain() {
    std::promise<void> entered, release;
    auto release_future = release.get_future().share();
    std::atomic<int> calls{0};
    AsyncAccessRecorder queue({.capacity = 4, .shards = 1, .batch_size = 1},
                              [&](AsyncAccessRecorder::Event&&) {
                                  if (calls.fetch_add(1) == 0) {
                                      entered.set_value();
                                      release_future.wait();
                                  }
                              });
    Eventually([&] { return queue.TryRecord({.access = Access()}); });
    const bool started =
        entered.get_future().wait_for(5s) == std::future_status::ready;
    if (!started) release.set_value();
    CHECK(started);
    const auto initial_drops = queue.Snapshot().dropped;
    // Capture failures before releasing the worker, so a failed check cannot
    // deadlock the queue's draining destructor during stack unwinding.
    std::vector<AccessObservation> events(5, {.access = Access()});
    const auto filled = queue.TryRecordBatch(std::move(events));
    const auto blocked = queue.Snapshot();
    const bool busy = !queue.WaitIdle(10ms);
    release.set_value();
    CHECK(filled == 4 && blocked.full == 1 && blocked.pending == 5 && busy);
    CHECK(queue.WaitIdle(5s));
    queue.Stop();
    CHECK(!queue.TryRecord({.access = Access()}));
    const auto stats = queue.Snapshot();
    CHECK(stats.accepted == 5 && stats.processed == 5);
    CHECK(stats.dropped == initial_drops + 2 && stats.pending == 0 &&
          stats.failed == 0);
    CHECK(stats.full == 1 && stats.stopped == 1 && stats.contended == 0);
}

void QueueConcurrentAccountingAndOrdering() {
    constexpr int producers = 8, attempts = 3000;
    std::vector<uint64_t> last(producers, 0);
    std::atomic<bool> ordered{true};
    AsyncAccessRecorder queue({.capacity = 256, .shards = 8, .batch_size = 32},
                              [&](AsyncAccessRecorder::Event&& event) {
                                  const int producer =
                                      std::stoi(event.access.object.key);
                                  if (event.access.latency_us <= last[producer])
                                      ordered = false;
                                  last[producer] = event.access.latency_us;
                              });
    std::vector<std::thread> threads;
    for (int i = 0; i < producers; ++i)
        threads.emplace_back([&, i] {
            for (int n = 1; n <= attempts; ++n) {
                auto access = Access(std::to_string(i));
                access.latency_us = n;
                queue.TryRecord({.access = std::move(access)});
            }
        });
    for (auto& thread : threads) thread.join();
    queue.Stop();
    const auto stats = queue.Snapshot();
    CHECK(ordered);
    CHECK(stats.accepted > 0);
    CHECK(stats.accepted + stats.dropped == producers * attempts);
    CHECK(stats.processed == stats.accepted && stats.pending == 0);
    CHECK(stats.dropped == stats.contended + stats.full && stats.stopped == 0);
}

void QueueSharedShardIntegrity() {
    // Several writers repeatedly wrap a non-power-of-two ring. Each ticket
    // we accepted must appear exactly once, even with long non-SSO strings.
    constexpr int writers = 8, per_writer = 4000;
    std::vector<std::vector<uint64_t>> sent(writers), seen(writers);
    const std::string key(100, 'k');
    AsyncAccessRecorder queue(
        {.capacity = 31, .shards = 1, .batch_size = 7},
        [&](AccessObservation&& event) {
            CHECK(event.access.object.key == key);
            seen.at(event.epoch).push_back(event.access.latency_us);
        });
    std::vector<std::thread> threads;
    std::atomic<bool> valid{true};
    for (int i = 0; i < writers; ++i) {
        threads.emplace_back([&, i] {
            for (int n = 0; n < per_writer; ++n) {
                auto record = Access(key);
                record.latency_us = n;
                if (queue.TryRecord({.access = std::move(record),
                                     .epoch = static_cast<uint64_t>(i)}))
                    sent[i].push_back(n);
                if (n % 64 == 0) {
                    const auto s = queue.Snapshot();
                    if (s.pending > s.accepted || s.processed > s.accepted)
                        valid = false;
                }
            }
        });
    }
    for (auto& thread : threads) thread.join();
    queue.Stop();
    const auto stats = queue.Snapshot();
    CHECK(valid && sent == seen && stats.accepted > 0);
    CHECK(stats.pending == 0 && stats.failed == 0);
    CHECK(stats.processed == stats.accepted);
    CHECK(stats.accepted + stats.full + stats.contended ==
          writers * per_writer);
}

void QueueReuseAndFailures() {
    uint64_t next = 0;
    bool ordered = true;
    AsyncAccessRecorder queue({.capacity = 1, .shards = 16, .batch_size = 256},
                              [&](AccessObservation&& event) {
                                  if (event.epoch != next++) ordered = false;
                                  if (event.epoch % 2 == 0)
                                      throw std::runtime_error("expected");
                              });
    CHECK(queue.TryRecordBatch({}) == 0);
    for (uint64_t i = 0; i < 64; ++i) {
        CHECK(queue.TryRecord({.access = Access(), .epoch = i}));
        CHECK(queue.WaitIdle(5s));
        CHECK(queue.Snapshot().pending == 0);
    }
    queue.Stop();
    CHECK(queue.TryRecordBatch({{.access = Access()}, {.access = Access()}}) ==
          0);
    const auto s = queue.Snapshot();
    CHECK(ordered && next == 64 && s.processed == 32 && s.failed == 32);
    CHECK(s.stopped == 2 && s.dropped == 2 && s.pending == 0);
}

void QueueExceptionIsolation() {
    AsyncAccessRecorder queue({.capacity = 16},
                              [](AsyncAccessRecorder::Event&&) {
                                  throw std::runtime_error("injected failure");
                              });
    Eventually([&] { return queue.TryRecord({.access = Access()}); });
    CHECK(queue.WaitIdle(5s));
    const auto stats = queue.Snapshot();
    CHECK(stats.accepted == 1 && stats.failed == 1 && stats.pending == 0);
    bool rejected = false;
    try {
        AsyncAccessRecorder invalid({.capacity = 0}, [](auto&&) {});
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

void EpochAndWindowSemantics() {
    uint64_t now = 1000000000;
    IoPatternCollectorImpl collector(
        {.access_window_ns = 2000000000, .now_ns = [&] { return now; }});
    auto access = Access();
    const auto epoch = collector.AccessEpoch(access.object);
    CHECK(collector.RecordAccessIfCurrent(access, epoch));
    collector.RecordTierEvent({.type = CacheEventType::kRemoved,
                               .object = access.object,
                               .source_tier = CacheTier::kL1Host});
    CHECK(!collector.RecordAccessIfCurrent(access, epoch));
    auto snapshot = collector.GetSnapshot();
    CHECK(snapshot.keys.size() == 1 && snapshot.keys[0].replica_tiers == 0);
    CHECK(snapshot.keys[0].access_count_window == 1);
    // An event for an unseen object must invalidate its queued observations
    // too.
    auto unseen = Access("unseen");
    const auto old = collector.AccessEpoch(unseen.object);
    collector.RecordTierEvent({.type = CacheEventType::kRemoved,
                               .object = unseen.object,
                               .source_tier = CacheTier::kL1Host});
    CHECK(!collector.RecordAccessIfCurrent(unseen, old));
    const auto before_delete = collector.AccessEpoch(access.object);
    collector.InvalidateAccess(access.object);
    CHECK(!collector.RecordAccessIfCurrent(access, before_delete));
    now += 4000000000;
    CHECK(collector.GetSnapshot().keys[0].access_count_window == 0);
    CHECK(collector.RecordAccessIfCurrent(
        access, collector.AccessEpoch(access.object)));
    CHECK(collector.GetSnapshot().keys[0].access_count_window == 1);
    CHECK(collector.dropped() == 3);
}

PolicyContext Context(size_t count) {
    PolicyContext context;
    for (size_t i = 0; i < count; ++i) {
        ObjectRef object{TenantId(i % 2 ? "a" : "b"), std::to_string(i / 2)};
        context.snapshot.keys.push_back(
            {.object = object,
             .access_count_window = 4,
             .block_size = 64,
             .replica_tiers = CacheTierBit(CacheTier::kL1Host) |
                              CacheTierBit(CacheTier::kLocalDisk)});
        context.analysis.keys.push_back({.object = object,
                                         .confidence = 1.0F,
                                         .idle_score = static_cast<float>(i)});
    }
    return context;
}

void PolicySemanticsAndIndexes() {
    auto context = Context(1000);
    ScoreBasedEvictionOps eviction;
    CHECK(eviction.Evaluate(context, CacheTier::kL1Host, 0).candidates.empty());
    auto before = eviction.Evaluate(context, CacheTier::kL1Host, 128);
    context.BuildIndexes();
    auto copy = context;  // Indexes must remain valid after copying and moving.
    auto moved = std::move(copy);
    auto after = eviction.Evaluate(moved, CacheTier::kL1Host, 128);
    CHECK(before.candidates.size() == 2 && after.candidates.size() == 2);
    CHECK(after.candidates[0].object == context.snapshot.keys.back().object);
    for (size_t i = 0; i < before.candidates.size(); ++i) {
        CHECK(before.candidates[i].object == after.candidates[i].object);
        CHECK(before.candidates[i].score == after.candidates[i].score);
        CHECK(after.candidates[i].action == EvictionAction::kEvict);
    }
    PrefixMatchAdmissionOps admission;
    CHECK(admission
              .Evaluate(context.snapshot.keys[0].object, CacheTier::kL1Host,
                        context)
              .decision == AdmissionDecision::kAdmit);
    CHECK(admission
              .Evaluate({TenantId("absent"), "0"}, CacheTier::kL1Host, context)
              .decision == AdmissionDecision::kDefer);
    context.snapshot.storage.push_back(
        {.tier = CacheTier::kL1Host, .memory_used_ratio = 0.95F});
    CHECK(admission
              .Evaluate(context.snapshot.keys[0].object, CacheTier::kL1Host,
                        context)
              .decision == AdmissionDecision::kRejectWatermark);
    context.tier_down = true;
    // All candidates already have a lower tier: demotion must do no work.
    CHECK(
        eviction.Evaluate(context, CacheTier::kL1Host, 128).candidates.empty());
    TraceBasedPrefetchOps prefetch;
    TraceHistory trace{{{.object = context.snapshot.keys[0].object,
                         .match_length = 1024,
                         .is_hit = true}}};
    const auto plan = prefetch.Evaluate(context, trace);
    CHECK(plan.candidates.size() == 1);
    CHECK(plan.candidates[0].source_tier == CacheTier::kLocalDisk);
}

void FeedbackMissingIsNotFailure() {
    PolicyFeedbackWindow feedback(3);
    feedback.Record({.hit_rate_delta = 0.0F});
    CHECK(feedback.Snapshot().prefetch_accuracy < 0);
    AdaptivePolicyTuner tuner;
    ScoreBasedEvictionConfig config;
    CHECK(!tuner.Tune(feedback.Snapshot(), config));
    feedback.Record({.prefetch_accuracy = 1.0F});
    CHECK(feedback.Snapshot().prefetch_accuracy == 1.0F);
    feedback.Record({.prefetch_accuracy = 0.0F});
    CHECK(feedback.Snapshot().prefetch_accuracy == 0.5F);
    CHECK(tuner.Tune({.prefetch_accuracy = 0.0F}, config));
}

void RuntimeAsyncAndShutdown() {
    IoPatternRuntime::Config config;
    config.enable_async_access = true;
    config.async_access.capacity = 512;
    config.admission_frequency_threshold = 1;
    std::promise<void> admitted;
    std::atomic<bool> signaled{false};
    IoPatternRuntime runtime({.admission =
                                  [&](const AdmissionResult&) {
                                      if (!signaled.exchange(true))
                                          admitted.set_value();
                                      return ErrorCode::OK;
                                  }},
                             config);
    auto access = Access();
    Eventually([&] {
        return runtime.TryRecordAccess(
            access, runtime.AccessEpoch(access.object), true);
    });
    CHECK(runtime.WaitForAccessIdle(5s));
    CHECK(runtime.Snapshot().keys.size() == 1);
    CHECK(admitted.get_future().wait_for(5s) == std::future_status::ready);
    const auto old = runtime.AccessEpoch(access.object);
    runtime.RecordTierEvent({.type = CacheEventType::kRemoved,
                             .object = access.object,
                             .source_tier = CacheTier::kL1Host});
    Eventually([&] { return runtime.TryRecordAccess(access, old); });
    CHECK(runtime.WaitForAccessIdle(5s));
    CHECK(runtime.Snapshot().keys[0].replica_tiers == 0);
    CHECK(runtime.ObservabilitySnapshot().report_drop_count ==
          1 + runtime.AccessStats().dropped);
    for (int i = 0; i < 256; ++i)
        runtime.TryRecordAccess(access, runtime.AccessEpoch(access.object));
    // Destructor drains queued accesses before stopping admission/report
    // workers.
}

void ConcurrentPolicyUpdates() {
    auto context = Context(2000);
    context.BuildIndexes();
    WorkloadPolicyEngine engine;
    std::atomic<bool> valid{true};
    std::thread reader([&] {
        for (int i = 0; i < 30; ++i)
            if (engine.PlanEviction(context, CacheTier::kL1Host, 64)
                    .candidates.size() != 1)
                valid = false;
    });
    for (int i = 0; i < 100; ++i) {
        engine.SetWorkloadType(i % 2 ? WorkloadType::kMixed
                                     : WorkloadType::kCodeAgent);
        engine.ApplyEvictionTuning(ScoreBasedEvictionConfig{});
        engine.SetSessionWorkloads({{"session", WorkloadType::kMixed, 1.0F}});
    }
    reader.join();
    CHECK(valid);
}

void StaleObservationModes() {
    for (bool async : {false, true}) {
        IoPatternRuntime::Config config;
        config.enable_async_access = async;
        IoPatternRuntime runtime({}, config);
        const auto access = Access();
        const auto epoch = runtime.AccessEpoch(access.object);
        runtime.InvalidateAccess(access.object);
        if (async) {
            Eventually(
                [&] { return runtime.TryRecordAccess(access, epoch, true); });
            CHECK(runtime.WaitForAccessIdle(5s));
        } else {
            runtime.ProcessAccess(
                {.access = access, .epoch = epoch, .admission = true});
        }
        CHECK(runtime.Snapshot().keys.empty());
        CHECK(runtime.ObservabilitySnapshot().report_drop_count ==
              1 + runtime.AccessStats().dropped);
    }
}

void BatchedAdmissionPreservesTouches() {
    IoPatternRuntime::Config config;
    config.admission_frequency_threshold = 1;
    std::promise<void> unblock;
    auto ready = unblock.get_future().share();
    std::atomic<int> calls{};
    IoPatternRuntime runtime({.admission =
                                  [&](const AdmissionResult&) {
                                      if (++calls == 1) ready.wait_for(10s);
                                      return ErrorCode::OK;
                                  }},
                             config);
    auto access = Access();
    runtime.RecordAccess(access.object.key, access);
    CHECK(runtime.ScheduleAdmission(access.object, CacheTier::kL1Host));
    Eventually([&] { return calls.load() == 1; });
    CHECK(runtime.ScheduleAdmission(access.object, CacheTier::kL1Host));
    CHECK(runtime.ScheduleAdmission(access.object, CacheTier::kL1Host));
    unblock.set_value();
    Eventually([&] { return calls.load() == 3; });
}

void PrefetchRequiresSubsequentRead() {
    uint64_t now = 1'000'000'000;
    IoPatternRuntime::Config config;
    config.collector.now_ns = [&] { return now; };
    config.enable_async_access = true;
    int prefetched = 0;
    IoPatternRuntime runtime(
        {.prefetch =
             [&](const PrefetchPlan& plan) {
                 prefetched += static_cast<int>(plan.candidates.size());
                 return ErrorCode::OK;
             }},
        config);
    auto access = Access();
    access.tier = CacheTier::kLocalDisk;
    access.observed_at_ns = now;
    runtime.RecordAccess(access.object.key, access);
    runtime.ReportInferenceMetrics(
        {.object = access.object, .prefix_fanout = 64, .match_length = 2048});
    ++now;
    runtime.Execute(
        CacheTier::kL1Host, 0,
        {.events = {
             {.object = access.object, .match_length = 2048, .is_hit = true}}});
    CHECK(prefetched == 1);
    auto submit = [&] {
        Eventually([&] {
            return runtime.TryRecordAccess(access,
                                           runtime.AccessEpoch(access.object));
        });
        CHECK(runtime.WaitForAccessIdle(5s));
    };
    submit();
    CHECK(runtime.FeedbackSnapshot().prefetch_accuracy < 0);
    access.operation = IoOperation::kPut;
    access.observed_at_ns = ++now;
    submit();
    CHECK(runtime.FeedbackSnapshot().prefetch_accuracy < 0);
    access.operation = IoOperation::kGet;
    access.observed_at_ns = ++now;
    submit();
    CHECK(runtime.FeedbackSnapshot().prefetch_accuracy == 1.0F);
}

void RuntimeInvalidConfiguration() {
    IoPatternRuntime::Config config;
    config.enable_async_access = true;
    config.report_driven_execution = true;
    config.async_access.capacity = 0;
    bool rejected = false;
    try {
        IoPatternRuntime runtime({}, config);
    } catch (const std::invalid_argument&) {
        rejected = true;
    }
    CHECK(rejected);
}

void AsyncMatchesSynchronousStatistics() {
    IoPatternRuntime::Config config;
    config.enable_async_access = true;
    config.async_access.capacity = 1024;
    // Equal clocks isolate aggregation semantics from execution delay.
    config.collector.now_ns = [] { return uint64_t{1000000000}; };
    IoPatternRuntime async({}, config);
    config.enable_async_access = false;
    IoPatternRuntime sync({}, config);
    for (int i = 0; i < 200; ++i) {
        auto access = Access(std::to_string(i % 10), i % 2 ? "a" : "b");
        access.observed_at_ns = 1000000000;
        access.operation = i % 3 ? IoOperation::kGet : IoOperation::kPut;
        access.overwrite = i % 4 == 0;
        access.write_batch_size = 16;
        sync.ProcessAccess(
            {.access = access, .epoch = sync.AccessEpoch(access.object)});
        Eventually([&] {
            return async.TryRecordAccess(access,
                                         async.AccessEpoch(access.object));
        });
    }
    CHECK(async.WaitForAccessIdle(5s));
    const auto a = async.Snapshot();
    const auto b = sync.Snapshot();
    CHECK(a.keys.size() == b.keys.size());
    for (size_t i = 0; i < a.keys.size(); ++i) {
        CHECK(a.keys[i].object == b.keys[i].object);
        CHECK(a.keys[i].access_count_window == b.keys[i].access_count_window);
        CHECK(a.keys[i].write_frequency == b.keys[i].write_frequency);
        CHECK(a.keys[i].overwrite_ratio == b.keys[i].overwrite_ratio);
        CHECK(a.keys[i].replica_tiers == b.keys[i].replica_tiers);
    }
}

void RuntimeBatchObservations() {
    IoPatternRuntime::Config config;
    config.collector.now_ns = [] { return uint64_t{99}; };
    config.enable_async_access = true;
    IoPatternRuntime runtime({}, config);
    auto access = Access();
    const auto stale = runtime.AccessEpoch(access.object);
    runtime.InvalidateAccess(access.object);
    const auto epoch = runtime.AccessEpoch(access.object);
    std::vector<AccessObservation> batch(65,
                                         {.access = access, .epoch = epoch});
    batch.front().epoch = stale;
    batch.back().access.operation = IoOperation::kPut;
    CHECK(runtime.TryRecordBatch(std::move(batch)) == 65);
    CHECK(runtime.WaitForAccessIdle(5s));
    const auto stats = runtime.AccessStats();
    CHECK(stats.accepted == 65 && stats.processed == 65 && stats.dropped == 0);
    CHECK(runtime.ObservabilitySnapshot().report_drop_count == 1);
    const auto snapshot = runtime.Snapshot();
    CHECK(snapshot.keys.size() == 1);
    CHECK(snapshot.keys.front().access_count_window == 64);
    CHECK(snapshot.keys.front().write_frequency == 1);
    CHECK(snapshot.keys.front().last_access_time_ns == 99);
}

void BenchmarkAccessLatency(bool async) {
    using Clock = std::chrono::steady_clock;
    constexpr size_t warmup = 1000, samples = 10000;
    IoPatternRuntime::Config config;
    config.enable_async_access = async;
    IoPatternRuntime runtime({}, config);
    std::vector<std::string> keys;
    for (size_t index = 0; index < 256; ++index)
        keys.push_back(std::string(64, 'k') + std::to_string(index));
    std::vector<int64_t> latency;
    latency.reserve(samples);
    size_t rejected = 0;
    auto due = Clock::now();
    const auto first = due;
    for (size_t index = 0; index < warmup + samples; ++index) {
        while (Clock::now() < due) std::this_thread::yield();
        const auto start = Clock::now();
        auto access = Access(keys[index % keys.size()]);
        access.observed_at_ns =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                start.time_since_epoch())
                .count();
        access.operation = index % 10 ? IoOperation::kGet : IoOperation::kPut;
        const auto epoch = runtime.AccessEpoch(access.object);
        bool accepted = true;
        if (async)
            accepted = runtime.TryRecordAccess(std::move(access), epoch);
        else
            runtime.ProcessAccess(
                {.access = std::move(access), .epoch = epoch});
        const auto end = Clock::now();
        if (index >= warmup) {
            latency.push_back(
                std::chrono::duration_cast<std::chrono::nanoseconds>(end -
                                                                     start)
                    .count());
            rejected += !accepted;
        }
        due = start + 100us;
    }
    const auto elapsed =
        std::chrono::duration<double>(Clock::now() - first).count();
    CHECK(runtime.WaitForAccessIdle(5s));
    CHECK(runtime.AccessStats().failed == 0);
    std::sort(latency.begin(), latency.end());
    std::cout << "mode,samples,offered_per_s,p50_ns,p99_ns,p999_ns,rejected\n"
              << (async ? "async" : "sync") << ',' << samples << ','
              << (warmup + samples) / elapsed << ',' << latency[samples / 2 - 1]
              << ',' << latency[samples * 99 / 100 - 1] << ','
              << latency[samples * 999 / 1000 - 1] << ',' << rejected << '\n';
}

void Benchmark(bool indexed) {
    std::cout << "keys,build_index_us,plan_us\n";
    for (size_t n : {1000, 10000, 100000}) {
        auto context = Context(n);
        const auto start = std::chrono::steady_clock::now();
        if (indexed) context.BuildIndexes();
        const auto index_end = std::chrono::steady_clock::now();
        ScoreBasedEvictionOps ops;
        const auto plan = ops.Evaluate(context, CacheTier::kL1Host, 6400);
        const auto end = std::chrono::steady_clock::now();
        CHECK(plan.candidates.size() == 100);
        std::cout << n << ','
                  << std::chrono::duration_cast<std::chrono::microseconds>(
                         index_end - start)
                         .count()
                  << ','
                  << std::chrono::duration_cast<std::chrono::microseconds>(
                         end - index_end)
                         .count()
                  << '\n';
    }
}
}  // namespace

int main(int argc, char** argv) {
    try {
        if (argc == 2 && (std::string(argv[1]) == "--access-latency-sync" ||
                          std::string(argv[1]) == "--access-latency-async")) {
            BenchmarkAccessLatency(std::string(argv[1]) ==
                                   "--access-latency-async");
            return 0;
        }
        if (argc > 1 && std::string(argv[1]) == "--benchmark") {
            Benchmark(true);
            return 0;
        }
        if (argc > 1 && std::string(argv[1]) == "--benchmark-unindexed") {
            Benchmark(false);
            return 0;
        }
        const std::pair<const char*, void (*)()> tests[] = {
            {"queue bound/drain", QueueBoundAndDrain},
            {"queue concurrent accounting/order",
             QueueConcurrentAccountingAndOrdering},
            {"queue exception isolation", QueueExceptionIsolation},
            {"shared shard integrity", QueueSharedShardIntegrity},
            {"single slot reuse and failures", QueueReuseAndFailures},
            {"runtime batch observations", RuntimeBatchObservations},
            {"epoch/window semantics", EpochAndWindowSemantics},
            {"policy semantics/indexes", PolicySemanticsAndIndexes},
            {"missing feedback", FeedbackMissingIsNotFailure},
            {"runtime async/shutdown", RuntimeAsyncAndShutdown},
            {"concurrent policy updates", ConcurrentPolicyUpdates},
            {"stale observation in both modes", StaleObservationModes},
            {"batched admissions preserve touches",
             BatchedAdmissionPreservesTouches},
            {"prefetch requires a subsequent read",
             PrefetchRequiresSubsequentRead},
            {"runtime constructor failure", RuntimeInvalidConfiguration},
            {"async/sync aggregation equivalence",
             AsyncMatchesSynchronousStatistics},
        };
        for (const auto& [name, test] : tests) {
            test();
            std::cout << "PASS " << name << '\n';
        }
    } catch (const std::exception& error) {
        std::cerr << "FAIL " << error.what() << '\n';
        return 1;
    }
}
