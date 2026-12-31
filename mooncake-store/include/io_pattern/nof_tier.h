#pragma once

#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "io_pattern/types.h"
#include "rpc_types.h"

namespace mooncake {

// Scoped to a single, explicitly selected memory segment and NoF namespace.
// No legacy Query/Copy API can export an untracked address from this table.
struct NofTierConfig {
    enum class Mode { Off, Plan, Copy, Full };
    Mode mode{Mode::Off};
    std::string prefix, tenant, memory, ssd;
    uint64_t idle_ms{30000}, cooldown_ms{10000}, timeout_ms{30000};
    uint64_t bytes_per_second{128ULL << 20}, iops{1024};
    uint64_t chunk{128ULL << 10}, block{4096}, max_bytes{1ULL << 30};
    uint64_t max_objects{100000}, hot_reads{4}, cycle_bytes{64ULL << 20};
    uint64_t high{85}, low{75}, max_grants{32768};
    bool sealed{false};
    static NofTierConfig Environment();
    bool Matches(const std::string& key) const {
        return mode != Mode::Off && !prefix.empty() &&
               key.compare(0, prefix.size(), prefix) == 0;
    }
};

class NofTier {
   public:
    using Clock = std::chrono::steady_clock;
    using Permit = std::shared_ptr<Replica>;
    using Allocate = std::function<Permit(bool, uint64_t)>;
    using Owner = std::function<bool(const UUID&)>;
    using Observe =
        std::function<void(const std::string&, uint64_t, bool, bool)>;

    NofTier(NofTierConfig config, Allocate allocate, Owner owner,
            Observe observe);
    ~NofTier();
    tl::expected<TierReply, ErrorCode> Handle(const UUID& client,
                                              const std::string& tenant,
                                              const TierRequest& request);
    void Plan(const io_pattern::PolicyContext& context, double memory_ratio,
              double nof_ratio, bool degraded);
    bool Matches(const std::string& key) const;

   private:
    struct State;
    std::unique_ptr<State> state_;
};

}  // namespace mooncake
