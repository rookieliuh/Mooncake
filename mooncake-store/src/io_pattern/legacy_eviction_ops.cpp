#include "io_pattern/legacy_eviction_ops.h"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace mooncake::io_pattern {

EvictionPlan LegacyEvictionOps::Evaluate(const PolicyContext& context,
                                         CacheTier tier,
                                         uint64_t target_bytes) const {
    // Preserve even an empty pressure request. The Master can still recover
    // its shortfall. The report driver suppresses empty background plans.
    EvictionPlan plan{.source_tier = tier, .target_bytes = target_bytes};
    if (context.tier_down) plan.tier_down_target_bytes = target_bytes;
    if (!strategy_ || target_bytes == 0) return plan;

    uint64_t remaining = target_bytes;
    const auto select = [&](const KeyMetrics& key) {
        EvictionCandidate candidate;
        candidate.object = key.object;
        candidate.bytes = key.block_size;
        if (context.tier_down) {
            candidate.action = EvictionAction::kTierDown;
            candidate.target_tier = CacheTier::kLocalDisk;
        }
        plan.candidates.push_back(std::move(candidate));
        remaining -= std::min(remaining, key.block_size);
    };

    if (dynamic_cast<LRUEvictionStrategy*>(strategy_.get())) {
        // The snapshot already has actual access times. Replaying AddKey in
        // snapshot order would turn a key's name into its apparent recency.
        std::vector<const KeyMetrics*> ordered;
        ordered.reserve(context.snapshot.keys.size());
        const bool unique =
            context.indexed &&
            context.key_index.size() == context.snapshot.keys.size();
        std::unordered_set<ObjectRef, ObjectRefHash> seen;
        for (const auto& key : context.snapshot.keys) {
            if (!IsEvictionEligible(context, tier, key)) continue;
            if (!unique && !seen.insert(key.object).second) continue;
            ordered.push_back(&key);
        }
        std::sort(ordered.begin(), ordered.end(),
                  [](const KeyMetrics* a, const KeyMetrics* b) {
                      if (a->last_access_time_ns != b->last_access_time_ns)
                          return a->last_access_time_ns < b->last_access_time_ns;
                      if (a->object.tenant_id != b->object.tenant_id)
                          return a->object.tenant_id < b->object.tenant_id;
                      return a->object.key < b->object.key;
                  });
        for (const auto* key : ordered) {
            select(*key);
            if (remaining == 0) break;
        }
        return plan;
    }

    // Keep FIFO survivors in their original order. The scoped index is local
    // to this snapshot. Only owned strings persist in the strategy.
    struct Entry {
        const KeyMetrics* metrics;
        bool queued{false};
    };
    using Index = std::unordered_map<std::string, Entry>;
    Index eligible;
    eligible.reserve(context.snapshot.keys.size());
    std::vector<const Index::value_type*> arrivals;
    arrivals.reserve(context.snapshot.keys.size());
    for (const auto& key : context.snapshot.keys) {
        if (!IsEvictionEligible(context, tier, key)) continue;
        auto [it, added] = eligible.try_emplace(
            key.object.tenant_id.MakeScopedKey(key.object.key), Entry{&key});
        if (added) arrivals.push_back(&*it);
    }
    std::lock_guard lock(mutex_);
    strategy_->RetainKeys([&](const std::string& scoped) {
        const auto it = eligible.find(scoped);
        if (it == eligible.end() || it->second.queued) return false;
        it->second.queued = true;
        return true;
    });
    for (const auto* entry : arrivals) {
        if (!entry->second.queued) strategy_->AddKey(entry->first);
    }
    while (remaining != 0) {
        const auto scoped = strategy_->EvictKey();
        if (scoped.empty()) break;
        const auto it = eligible.find(scoped);
        if (it == eligible.end()) continue;
        select(*it->second.metrics);
        eligible.erase(it);
    }
    return plan;
}

}  // namespace mooncake::io_pattern
