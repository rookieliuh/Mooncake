#pragma once

// Standalone core tests only: replace the platform-specific profiling backend,
// not any collector, queue, analyzer, policy or runtime implementation.
enum class PerfKey {
#define PERF_KEY_DEF(key, ...) key,
#include "mooncake_perf_points.def"
#undef PERF_KEY_DEF
};
namespace SpDiag {
enum class PerfLevel { SUB_SYSTEM };
class PerfPoint {
   public:
    PerfPoint(PerfKey, PerfLevel) {}
    void Start() {}
    void End(int) {}
};
}  // namespace SpDiag
