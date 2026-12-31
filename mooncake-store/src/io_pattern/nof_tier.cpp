#include "io_pattern/nof_tier.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cstdlib>
#include <deque>
#include <map>
#include <mutex>
#include <stdexcept>
#include <unordered_map>

#include <glog/logging.h>

namespace mooncake {
namespace {
using Result = tl::expected<TierReply, ErrorCode>;
using Clock = NofTier::Clock;
using Permit = NofTier::Permit;
using Mode = NofTierConfig::Mode;
using namespace std::chrono_literals;

std::string Setting(const char* name, const char* fallback = "") {
    const auto* value = std::getenv(name);
    return value ? value : fallback;
}

void Number(const char* name, uint64_t& dst) {
    auto text = Setting(name);
    if (text.empty()) return;
    auto end = text.data() + text.size();
    auto [pos, ec] = std::from_chars(text.data(), end, dst);
    if (pos != end || ec != std::errc() || !dst || dst > (1ULL << 48))
        throw std::invalid_argument(name);
}

constexpr size_t kShards = 64;
struct Object {
    Permit memory, ssd;
    uint64_t bytes{};
    Clock::time_point accessed{}, moved{};
    UUID writer{}, moving{};
    uint64_t reads{}, checksum{};
    bool sealed{};
};

// A grant is the lifetime proof. Never reap a grant merely because a
// deadline expired. A disconnected reader can cost space, never data.
struct Grant {
    UUID client;
    std::string key;
    TierOp op;
    Permit source, dest;
    uint64_t bytes;
    Clock::time_point deadline;
    bool cancelled{};
};
struct Shard {
    std::mutex mutex;
    std::unordered_map<std::string, Object> objects;
    std::map<UUID, Grant> grants;
    std::map<UUID, std::pair<UUID, TierOp>> terminal;
    std::deque<UUID> history;
    UUID sequence = generate_uuid();
};
struct Candidate {
    std::string key;
    double priority;
    bool warm;
};
size_t Index(const std::string& key) {
    return std::hash<std::string>{}(key) % kShards;
}
UUID GrantId(Shard& shard, size_t index) {
    // One random starting point per shard. The shard lock already serializes
    // grant creation, so GET needs neither a global counter nor RNG work.
    auto id = shard.sequence;
    ++shard.sequence.second;
    id.first = (id.first & ~uint64_t(kShards - 1)) | index;
    return id;
}
bool Valid(const Permit& replica) {
    return replica && !replica->has_invalid_mem_handle() &&
           !replica->has_invalid_nof_handle();
}
}  // namespace

NofTierConfig NofTierConfig::Environment() {
    NofTierConfig c;
    auto mode = Setting("MC_TIER_MODE", "off");
    if (mode == "off") return c;
    if (mode == "plan")
        c.mode = Mode::Plan;
    else if (mode == "copy")
        c.mode = Mode::Copy;
    else if (mode == "full")
        c.mode = Mode::Full;
    else
        throw std::invalid_argument("MC_TIER_MODE");
    c.prefix = Setting("MC_TIER_PREFIX");
    c.tenant = Setting("MC_TIER_TENANT", "default");
    c.memory = Setting("MC_TIER_MEMORY");
    c.ssd = Setting("MC_TIER_SSD");
    c.sealed = Setting("MC_TIER_IMMUTABLE") == "1";
    Number("MC_TIER_IDLE_MS", c.idle_ms);
    Number("MC_TIER_COOLDOWN_MS", c.cooldown_ms);
    Number("MC_TIER_TIMEOUT_MS", c.timeout_ms);
    Number("MC_TIER_BYTES_SEC", c.bytes_per_second);
    Number("MC_TIER_IOPS", c.iops);
    Number("MC_TIER_CHUNK", c.chunk);
    Number("MC_TIER_BLOCK", c.block);
    Number("MC_TIER_MAX_BYTES", c.max_bytes);
    Number("MC_TIER_MAX_OBJECTS", c.max_objects);
    Number("MC_TIER_HOT_READS", c.hot_reads);
    Number("MC_TIER_CYCLE_BYTES", c.cycle_bytes);
    Number("MC_TIER_HIGH", c.high);
    Number("MC_TIER_LOW", c.low);
    Number("MC_TIER_MAX_GRANTS", c.max_grants);
    if (c.prefix.empty() || c.memory.empty() || c.ssd.empty() ||
        c.tenant.empty() || !TenantId(c.tenant).IsValid() || c.high > 100 ||
        c.low >= c.high || c.chunk % c.block || c.chunk > (16ULL << 20) ||
        c.block < 512 || (c.block & (c.block - 1)) || c.timeout_ms > 86400000 ||
        c.idle_ms > 86400000 || c.cooldown_ms > 86400000 ||
        c.max_grants < kShards || c.bytes_per_second < c.chunk)
        throw std::invalid_argument("Invalid MC_TIER_* scope or limits");
    return c;
}

struct NofTier::State {
    NofTierConfig cfg;
    Allocate allocate;
    Owner owner;
    Observe observe;
    std::array<Shard, kShards> shards;
    std::mutex planner;
    std::deque<Candidate> queue;
    std::atomic<uint64_t> logical{0}, count{0};
    std::atomic<uint64_t> copied{0}, promoted{0}, retired{0}, aborted{0};
    bool pressure{false}, paused{false};
    Clock::time_point last{};
    UUID running{};
    std::mutex dispatch;
    State(NofTierConfig c, Allocate a, Owner o, Observe ob)
        : cfg(std::move(c)),
          allocate(std::move(a)),
          owner(std::move(o)),
          observe(std::move(ob)) {}

    bool Reserve(uint64_t n) {
        auto used = logical.load();
        do {
            if (n > cfg.max_bytes - used) return false;
        } while (!logical.compare_exchange_weak(used, used + n));
        return true;
    }

    // Check a request against exactly the allocation that produced it.
    Result Begin(const UUID& client, const TierRequest& req,
                 bool warm = false) {
        size_t index = Index(req.key);
        auto& s = shards[index];
        const auto now = Clock::now();
        const bool migration = req.op == TierOp::Poll;
        Permit src, dst;
        uint64_t bytes = req.bytes;
        uint64_t reserved = 0;
        std::unique_lock lock(s.mutex);
        const auto id = GrantId(s, index);
        if (s.grants.size() >= cfg.max_grants / kShards || s.grants.count(id) ||
            s.terminal.count(id))
            return tl::unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
        auto it = s.objects.find(req.key);
        if (it == s.objects.end()) {
            if (req.op != TierOp::BeginWrite)
                return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
            if (count.fetch_add(1) >= cfg.max_objects) {
                --count;
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            it = s.objects.try_emplace(req.key).first;
        }
        auto& obj = it->second;
        if (req.op == TierOp::Read) {
            src = obj.memory ? obj.memory : obj.ssd;
            if (!Valid(src)) return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
            bytes = obj.bytes;
            obj.accessed = now;
            ++obj.reads;
            s.grants.emplace(id, Grant{client,
                                       req.key,
                                       req.op,
                                       src,
                                       {},
                                       bytes,
                                       Clock::time_point::max()});
            lock.unlock();
            observe(req.key, bytes, false, src->is_nof_replica());
            return TierReply{id, bytes, {src->get_descriptor()}, 0, 0, 0, {}};
        }
        if (obj.writer != UUID{})
            return tl::unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
        if (migration) {
            src = warm ? obj.ssd : obj.memory;
            if (obj.moving != UUID{} || !Valid(src) ||
                (warm ? bool(obj.memory) : bool(obj.ssd)) ||
                (!warm &&
                 now - obj.accessed < std::chrono::milliseconds(cfg.idle_ms)) ||
                (warm && obj.reads < cfg.hot_reads))
                return tl::unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
            bytes = obj.bytes;
            obj.moving = id;
        } else {
            if (obj.sealed)
                return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            reserved = bytes > obj.bytes ? bytes - obj.bytes : 0;
            if (!Reserve(reserved)) {
                if (!obj.bytes) {
                    s.objects.erase(it);
                    --count;
                }
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            obj.writer = id;
        }
        lock.unlock();
        try {
            dst = allocate(migration && !warm, bytes);
        } catch (const std::exception& e) {
            LOG(ERROR) << "[NOF-TIER] allocation: " << e.what();
        }
        lock.lock();
        it = s.objects.find(req.key);
        if (it == s.objects.end() ||
            (migration ? it->second.moving : it->second.writer) != id) {
            logical -= reserved;
            return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        auto& current = it->second;
        if (!Valid(dst) ||
            (migration && (current.writer != UUID{} || !Valid(src) ||
                           (warm ? current.ssd : current.memory) != src))) {
            (migration ? current.moving : current.writer) = {};
            logical -= reserved;
            if (!current.bytes) {
                s.objects.erase(it);
                --count;
            }
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        s.grants.emplace(
            id,
            Grant{client, req.key, req.op, src, dst, bytes,
                  Clock::now() + std::chrono::milliseconds(cfg.timeout_ms)});
        const auto checksum = current.checksum;
        lock.unlock();
        TierReply reply{id, bytes, {dst->get_descriptor()}, 0, 0, 0, {}};
        if (migration) {
            reply.replicas.push_back(src->get_descriptor());
            reply.checksum = checksum;
            reply.chunk = cfg.chunk;
            reply.rate = cfg.bytes_per_second;
            reply.iops = cfg.iops;
        }
        return reply;
    }

    Result End(const UUID& client, const TierRequest& req) {
        auto& s = shards[req.id.first % kShards];
        Permit old_memory, old_ssd;
        Grant done{};
        std::unique_lock lock(s.mutex);
        auto it = s.grants.find(req.id);
        if (it == s.grants.end()) {
            auto prior = s.terminal.find(req.id);
            if (prior != s.terminal.end() && prior->second.first == client &&
                prior->second.second == req.op)
                return TierReply{};
            return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        auto& g = it->second;
        const bool migration = g.op == TierOp::Poll;
        if (client != g.client || g.op == TierOp::Read ||
            (!migration && (g.key != req.key || req.op == TierOp::Finish)) ||
            (migration && req.op != TierOp::Finish && req.op != TierOp::Cancel))
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        // Cancel is a positive drain acknowledgement, not a timeout signal.
        const bool cancel =
            req.op == TierOp::Cancel || req.op == TierOp::AbortWrite;
        bool publish = !cancel && !g.cancelled && req.bytes == g.bytes &&
                       Clock::now() < g.deadline && Valid(g.dest);
        auto entry = s.objects.find(g.key);
        if (entry == s.objects.end()) {
            publish = false;
        } else {
            auto& obj = entry->second;
            if (migration) {
                bool warm = g.dest->is_memory_replica();
                publish &= obj.moving == req.id && obj.writer == UUID{} &&
                           Valid(g.source) &&
                           (warm ? obj.ssd : obj.memory) == g.source;
                if (warm && req.checksum != obj.checksum) publish = false;
                if (obj.moving == req.id) obj.moving = {};
                if (publish) {
                    g.dest->mark_complete();
                    (warm ? obj.memory : obj.ssd) = g.dest;
                    obj.checksum = req.checksum;
                    obj.moved = Clock::now();
                    obj.reads = 0;
                    (warm ? promoted : copied) += g.bytes;
                }
            } else if (obj.writer == req.id) {
                obj.writer = {};
                if (publish) {
                    if (obj.bytes > g.bytes) logical -= obj.bytes - g.bytes;
                    g.dest->mark_complete();
                    old_memory = std::move(obj.memory);
                    old_ssd = std::move(obj.ssd);
                    obj.memory = g.dest;
                    obj.moving = {};
                    obj.bytes = g.bytes;
                    obj.accessed = obj.moved = Clock::now();
                    obj.reads = 0;
                    obj.sealed = cfg.sealed;
                } else {
                    if (g.bytes > obj.bytes) logical -= g.bytes - obj.bytes;
                    if (!obj.bytes) {
                        s.objects.erase(entry);
                        --count;
                    }
                }
            } else {
                publish = false;
            }
        }
        if (!publish) ++aborted;
        done = std::move(g);
        s.grants.erase(it);
        if (publish || cancel) {
            s.history.push_back(req.id);
            s.terminal[req.id] = {client, req.op};
            if (s.history.size() > 1024) {
                s.terminal.erase(s.history.front());
                s.history.pop_front();
            }
        }
        lock.unlock();
        if (migration) {
            std::lock_guard guard(dispatch);
            if (running == req.id) running = {};
        } else if (publish) {
            observe(done.key, done.bytes, true, false);
        }
        if (!publish && !cancel)
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        return TierReply{};
    }

    Result Poll(const UUID& client) {
        if (cfg.mode == Mode::Plan || !owner(client))
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        std::lock_guard worker_lock(dispatch);
        if (running != UUID{}) return TierReply{};
        Candidate pick;
        {
            std::lock_guard guard(planner);
            if (queue.empty() || paused || (pressure && queue.front().warm))
                return TierReply{};
            pick = std::move(queue.front());
            queue.pop_front();
        }
        TierRequest req;
        req.op = TierOp::Poll;
        req.key = pick.key;
        auto result = Begin(client, req, pick.warm);
        if (result) {
            running = result->id;
        }
        return result;
    }

    Result Handle(const UUID& client, const TierRequest& req) {
        if (req.releases.size() > 1024)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        for (auto id : req.releases) {
            Permit released;
            auto& shard = shards[id.first % kShards];
            std::lock_guard guard(shard.mutex);
            auto it = shard.grants.find(id);
            if (it != shard.grants.end() && it->second.op == TierOp::Read &&
                it->second.client == client) {
                released = std::move(it->second.source);
                shard.grants.erase(it);
            }
        }
        switch (req.op) {
            case TierOp::Release:
                return TierReply{};
            case TierOp::Status: {
                TierReply r;
                r.bytes = logical.load();
                r.status = "objects=" + std::to_string(count.load()) +
                           " copied=" + std::to_string(copied.load()) +
                           " retired=" + std::to_string(retired.load()) +
                           " promoted=" + std::to_string(promoted.load()) +
                           " aborted=" + std::to_string(aborted.load());
                return r;
            }
            case TierOp::Poll:
                return Poll(client);
            case TierOp::Finish:
            case TierOp::Cancel:
            case TierOp::CommitWrite:
            case TierOp::AbortWrite:
                return End(client, req);
            default:
                break;
        }
        if (!cfg.Matches(req.key) || req.key.size() > 4096)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        if (req.op == TierOp::BeginWrite) {
            if (!req.bytes || req.bytes % cfg.block ||
                req.bytes > cfg.max_bytes)
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            return Begin(client, req);
        }
        if (req.op == TierOp::Read) return Begin(client, req);
        auto& shard = shards[Index(req.key)];
        Object removed;
        std::lock_guard guard(shard.mutex);
        auto it = shard.objects.find(req.key);
        if (it == shard.objects.end())
            return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        auto& o = it->second;
        if (o.writer != UUID{})
            return tl::unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
        if (req.op == TierOp::Seal) {
            o.sealed = true;
            return TierReply{};
        }
        if (req.op != TierOp::Remove || o.sealed)
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        // Outstanding grants keep both old allocations alive, including
        // across a delete/recreate with the same key.
        logical -= o.bytes;
        --count;
        removed = std::move(o);
        shard.objects.erase(it);
        return TierReply{};
    }
};

NofTier::NofTier(NofTierConfig config, Allocate alloc, Owner owner, Observe obs)
    : state_(std::make_unique<State>(std::move(config), std::move(alloc),
                                     std::move(owner), std::move(obs))) {}
NofTier::~NofTier() = default;

bool NofTier::Matches(const std::string& key) const {
    return state_->cfg.Matches(key);
}

Result NofTier::Handle(const UUID& client, const std::string& tenant,
                       const TierRequest& request) {
    if (tenant != state_->cfg.tenant || state_->cfg.mode == Mode::Off)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    return state_->Handle(client, request);
}

void NofTier::Plan(const io_pattern::PolicyContext& ctx, double memory_ratio,
                   double nof_ratio, bool degraded) {
    auto& st = *state_;
    const auto& cfg = st.cfg;
    const auto now = Clock::now();
    std::lock_guard plan(st.planner);
    if (st.last != Clock::time_point{} && now - st.last < 250ms) return;
    st.last = now;
    st.queue.clear();
    st.paused = degraded || !(memory_ratio >= 0 && nof_ratio >= 0);
    if (memory_ratio * 100 >= cfg.high) st.pressure = true;
    if (memory_ratio * 100 <= cfg.low) st.pressure = false;

    // Deadline revokes publication only. Do not erase grants: delayed device
    // access must never hit a reused allocation. Bound outstanding state.
    size_t outstanding = 0, timed_out = 0;
    for (auto& s : st.shards) {
        std::lock_guard guard(s.mutex);
        outstanding += s.grants.size();
        for (auto& [id, g] : s.grants) {
            if (now < g.deadline) continue;
            ++timed_out;
            if (g.cancelled) continue;
            g.cancelled = true;
            auto it = s.objects.find(g.key);
            if (g.op == TierOp::BeginWrite && it != s.objects.end() &&
                it->second.writer == id) {
                auto& obj = it->second;
                obj.writer = {};
                if (g.bytes > obj.bytes) st.logical -= g.bytes - obj.bytes;
                if (!obj.bytes) {
                    s.objects.erase(it);
                    --st.count;
                }
            }
        }
    }
    if (timed_out) st.paused = true;
    std::vector<Candidate> candidates;
    if (!st.paused) {
        for (const auto& key : ctx.snapshot.keys) {
            if (key.object.tenant_id.value() != cfg.tenant ||
                !cfg.Matches(key.object.key) || key.pinned)
                continue;
            auto p = ctx.pattern_index.find(key.object);
            if (p == ctx.pattern_index.end()) continue;
            const auto& pattern = ctx.analysis.keys[p->second];
            const double score = pattern.idle_score - pattern.frequency_score -
                                 pattern.prefix_score - pattern.recompute_score;
            candidates.push_back({key.object.key, score, false});
        }
    }
    std::sort(
        candidates.begin(), candidates.end(),
        [](const auto& a, const auto& b) { return a.priority > b.priority; });
    uint64_t budget = cfg.cycle_bytes;
    uint64_t selected = 0;
    for (auto& c : candidates) {
        if (!budget || selected >= 256) break;
        Permit retiring;
        auto& s = st.shards[Index(c.key)];
        std::unique_lock lock(s.mutex, std::try_to_lock);
        if (!lock) continue;
        auto it = s.objects.find(c.key);
        if (it == s.objects.end()) continue;
        auto& o = it->second;
        if (!o.bytes || o.bytes > budget || o.writer != UUID{} ||
            o.moving != UUID{} ||
            now - o.moved < std::chrono::milliseconds(cfg.cooldown_ms))
            continue;
        const bool cold =
            now - o.accessed >= std::chrono::milliseconds(cfg.idle_ms);
        // If pressure arrived before pre-copy, still allow bounded cold
        // writes from existing memory. Never allocate a warm target here.
        if (st.pressure && cfg.mode == Mode::Full && o.ssd) {
            if (!cold || !Valid(o.memory) || !Valid(o.ssd)) continue;
            // Linearization point for D -> N. Existing readers retain M1.
            retiring = std::move(o.memory);
            o.moved = now;
            o.reads = 0;
            st.retired += o.bytes;
        } else if (!o.memory) {
            if (cfg.mode != Mode::Full || !Valid(o.ssd) ||
                o.reads < cfg.hot_reads || cold || memory_ratio * 100 > cfg.low)
                continue;
            c.warm = true;
        } else if (!cold || o.ssd || nof_ratio * 100 >= cfg.high) {
            continue;
        }
        budget -= o.bytes;
        ++selected;
        lock.unlock();
        if (!retiring && cfg.mode != Mode::Plan)
            st.queue.push_back(std::move(c));
    }
    LOG(INFO) << "[NOF-TIER] selected=" << selected
              << " queued=" << st.queue.size() << " pressure=" << st.pressure
              << " pending=" << outstanding << " expired=" << timed_out
              << " copied=" << st.copied.load()
              << " retired=" << st.retired.load()
              << " promoted=" << st.promoted.load()
              << " aborted=" << st.aborted.load();
}

}  // namespace mooncake
