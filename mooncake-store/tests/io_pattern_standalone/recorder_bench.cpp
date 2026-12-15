// Standalone open-loop comparison. Build this same source against both
// revisions of async_access_recorder.cpp. The sink counts keys, not policies.
#include "io_pattern/async_access_recorder.h"
#include "random.h"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <iostream>
#include <latch>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {
using namespace mooncake;
using namespace mooncake::io_pattern;
using Clock = std::chrono::steady_clock;
constexpr size_t kKeys = 20000, kHot = 200;

template <class Recorder>
size_t Submit(Recorder& recorder, std::vector<AccessObservation>& events) {
    if (events.size() == 1)
        return recorder.TryRecord(std::move(events.front()));
    if constexpr (requires { recorder.TryRecordBatch(std::move(events)); }) {
        return recorder.TryRecordBatch(std::move(events));
    } else {
        size_t accepted = 0;
        for (auto& event : events)
            accepted += recorder.TryRecord(std::move(event));
        return accepted;
    }
}

template <class Stats>
void PrintReasons(const Stats& stats) {
    if constexpr (requires {
                      stats.contended;
                      stats.full;
                      stats.stopped;
                  }) {
        if (stats.dropped != stats.contended + stats.full + stats.stopped)
            throw std::runtime_error("rejection totals disagree");
        std::cout << stats.contended << ',' << stats.full << ','
                  << stats.stopped;
    } else {
        std::cout << "NA,NA,NA";
    }
}

struct alignas(64) Writer {
    std::vector<uint64_t> offered = std::vector<uint64_t>(kKeys);
    uint64_t accepted = 0;
    uint64_t late = 0;
    Clock::time_point finished;
};

int Run(int argc, char** argv) {
    if (argc != 7 && argc != 8) {
        std::cerr << "usage: recorder_bench threads events_per_s seconds "
                     "batch uniform|hot|single seed [per_key.csv]\n";
        return 2;
    }
    const auto writers = std::stoull(argv[1]);
    const auto rate = std::stoull(argv[2]);
    const auto seconds = std::stoull(argv[3]);
    const auto batch = std::stoull(argv[4]);
    const std::string distribution = argv[5];
    const auto seed = std::stoull(argv[6]);
    if (!writers || writers > 256 || !rate || rate > 10000000 || !seconds ||
        seconds > 600 || !batch || batch > 4096 ||
        (distribution != "uniform" && distribution != "hot" &&
         distribution != "single"))
        throw std::invalid_argument("invalid workload");

    const uint64_t groups = rate * seconds / batch;
    if (groups < writers || groups < 2)
        throw std::invalid_argument("too few groups");
    std::vector<std::string> keys;
    for (size_t i = 0; i < kKeys; ++i)
        keys.push_back(std::string(64, 'k') + std::to_string(i));
    std::vector<Writer> data(writers);
    std::vector<uint64_t> received(kKeys);
    AsyncAccessRecorder queue({}, [&](AccessObservation&& event) {
        ++received.at(event.epoch);  // Key index in this synthetic trace.
    });

    std::latch ready(static_cast<std::ptrdiff_t>(writers)), go(1);
    Clock::time_point start;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < writers; ++i) {
        threads.emplace_back([&, i] {
            auto& writer = data[i];
            RandomEngine rng(seed + i);
            std::vector<AccessObservation> events;
            events.reserve(batch);
            ready.count_down();
            go.wait();
            // Interleave writers on one global timeline. Record scheduling
            // slips, as catch-up traffic can look like queue contention.
            for (uint64_t group = i; group < groups; group += writers) {
                events.clear();
                for (size_t j = 0; j < batch; ++j) {
                    size_t id = 0;
                    if (distribution == "uniform")
                        id = randomIndex(kKeys, rng);
                    else if (distribution == "hot")
                        id = randomIndex(10, rng) < 9
                                 ? randomIndex(kHot, rng)
                                 : kHot + randomIndex(kKeys - kHot, rng);
                    ++writer.offered[id];
                    events.push_back(
                        {.access = {.object = {TenantId::Default(), keys[id]},
                                    .block_size = 2048,
                                    .tier = CacheTier::kL1Host,
                                    .is_hit = true},
                         .epoch = id});
                }
                const auto due =
                    start + std::chrono::nanoseconds(group * batch *
                                                     1000000000ULL / rate);
                while (Clock::now() < due) std::this_thread::yield();
                if (Clock::now() - due > std::chrono::microseconds(100))
                    ++writer.late;
                writer.accepted += Submit(queue, events);
            }
            writer.finished = Clock::now();
        });
    }
    ready.wait();
    start = Clock::now() + std::chrono::milliseconds(10);
    go.count_down();
    for (auto& thread : threads) thread.join();
    if (!queue.WaitIdle(std::chrono::seconds(10)))
        throw std::runtime_error("drain timeout");
    const auto drained = Clock::now();
    queue.Stop();
    const auto stats = queue.Snapshot();
    uint64_t accepted = 0, late = 0;
    std::vector<uint64_t> offered(kKeys);
    auto end = start;
    for (const auto& writer : data) {
        end = std::max(end, writer.finished);
        accepted += writer.accepted;
        late += writer.late;
        for (size_t i = 0; i < kKeys; ++i) offered[i] += writer.offered[i];
    }
    const auto count = groups * batch;
    if (stats.pending || stats.failed || stats.accepted != accepted ||
        accepted + stats.dropped != count || accepted != stats.processed ||
        std::accumulate(received.begin(), received.end(), uint64_t{}) !=
            accepted)
        throw std::runtime_error("accounting mismatch");
    if (argc == 8) {
        std::ofstream detail;
        detail.exceptions(std::ios::failbit | std::ios::badbit);
        detail.open(argv[7]);
        detail << "index,offered,received\n";
        for (size_t i = 0; i < kKeys; ++i)
            detail << i << ',' << offered[i] << ',' << received[i] << '\n';
        detail.close();
    }
    const auto elapsed = std::chrono::duration<double>(end - start).count();
    if (elapsed <= 0) throw std::runtime_error("invalid elapsed time");
    std::cout
        << "threads,target_per_s,seconds,batch,distribution,seed,attempts,"
           "actual_per_s,groups_late_100us,groups,accepted,processed,"
           "failed,pending,dropped,contended,full,stopped,drain_us\n"
        << writers << ',' << rate << ',' << seconds << ',' << batch << ','
        << distribution << ',' << seed << ',' << count << ',' << count / elapsed
        << ',' << late << ',' << groups << ',' << accepted << ','
        << stats.processed << ',' << stats.failed << ',' << stats.pending << ','
        << stats.dropped << ',';
    PrintReasons(stats);
    std::cout << ','
              << std::chrono::duration_cast<std::chrono::microseconds>(drained -
                                                                       end)
                     .count()
              << '\n';
    return 0;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        return Run(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
