#pragma once

#include <cstdint>

#include "io_pattern/types.h"
#include "error_code.h"

namespace mooncake::io_pattern {

// Whether the object already has a replica deeper in the storage ladder, which
// is what makes evicting this copy safe. Compared by TierDepth rather than by
// enum value: kLocalDisk is declared last for wire compatibility but sits
// directly below host memory, so index order is not storage order.
inline bool HasLowerTierReplica(const KeyMetrics& key, CacheTier tier) {
    const int depth = TierDepth(tier);
    for (const CacheTier candidate : kAllCacheTiers) {
        if (TierDepth(candidate) <= depth) {
            continue;
        }
        if (key.replica_tiers & CacheTierBit(candidate)) {
            return true;
        }
    }
    return false;
}

// A demotion keeps the source replica. Skip keys already copied down so
// subsequent passes can make progress. They remain eligible for reclaim.
inline bool IsEvictionEligible(const PolicyContext& context, CacheTier tier,
                               const KeyMetrics& key) {
    return (key.replica_tiers & CacheTierBit(tier)) && !key.pinned &&
           key.idle_time_us >= context.min_idle_time_us &&
           !(context.tier_down && HasLowerTierReplica(key, tier));
}

// Produces an eviction plan; it does not move or delete data.
class EvictionOps {
   public:
    virtual ~EvictionOps() = default;

    // Returns a complete plan carrying tenant, score and byte metadata.
    virtual EvictionPlan Evaluate(const PolicyContext& context, CacheTier tier,
                                  uint64_t target_bytes) const = 0;

};

// Produces a prefetch plan; execution belongs to PrefetchExecutor.
class PrefetchOps {
   public:
    virtual ~PrefetchOps() = default;

    // Returns a complete plan carrying strategy, timeout and confidence.
    virtual PrefetchPlan Evaluate(const PolicyContext& context,
                                  const TraceHistory& trace) const = 0;
};

// Decides whether an object may enter a target tier.
class AdmissionOps {
   public:
    virtual ~AdmissionOps() = default;

    // Returns a complete decision carrying tenant identity and confidence.
    virtual AdmissionResult Evaluate(const ObjectRef& object,
                                     CacheTier target_tier,
                                     const PolicyContext& context) const = 0;
};

// Data movement is a client-side seam. Keeping it separate prevents a
// SubMaster-side prefetch planner from depending on a concrete storage client.
class PrefetchExecutor {
   public:
    virtual ~PrefetchExecutor() = default;

    virtual ErrorCode Execute(const PrefetchPlan& plan) = 0;
};

}  // namespace mooncake::io_pattern
