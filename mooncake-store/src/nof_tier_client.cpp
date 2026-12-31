#include "client_service.h"
#include "crc_checksum.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <glog/logging.h>

namespace mooncake {
namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

// An unsuccessful transfer may still have device references. Keep its local
// allocation too. Only a process/device drain may clear this quarantine.
template <class T>
void Quarantine(std::shared_ptr<T> hold) {
    static auto* mutex = new std::mutex;
    static auto* retained = new std::vector<std::shared_ptr<T>>;
    std::lock_guard lock(*mutex);
    retained->push_back(std::move(hold));
    LOG(ERROR) << "[NOF-TIER] uncertain I/O; retaining local allocation";
}

bool Within(const Segment& segment, uintptr_t address, uint64_t length) {
    return address >= segment.base && length <= segment.size &&
           address - segment.base <= segment.size - length;
}
}  // namespace

bool Client::HasTierKeys(const std::vector<std::string>& keys) const {
    return !tier_prefix_.empty() &&
           std::any_of(keys.begin(), keys.end(),
                       [this](const auto& key) { return IsTierKey(key); });
}

void Client::StartTier() {
#ifdef USE_NOF
    const auto* prefix = std::getenv("MC_TIER_PREFIX");
    if (!prefix || !*prefix) return;
    tier_prefix_ = prefix;
    tier_running_ = true;
    tier_flush_ = std::thread([this] {
        while (tier_running_) {
            std::this_thread::sleep_for(5ms);
            FlushTierReads();
        }
    });
    const auto* worker = std::getenv("MC_TIER_WORKER");
    if (!worker || std::string(worker) != "1") return;
    tier_worker_ = std::thread([this] {
        while (tier_running_) {
            try {
                if (task_poll_running_) {
                    TierRequest req;
                    req.op = TierOp::Poll;
                    auto job = master_client_.TierAccess(req);
                    if (job && !job->replicas.empty()) {
                        RunTierTask(*job);
                        continue;
                    }
                }
            } catch (const std::exception& e) {
                LOG(ERROR) << "[NOF-TIER] worker: " << e.what();
            }
            std::this_thread::sleep_for(50ms);
        }
    });
#endif
}

void Client::StopTier() {
    if (!tier_running_.exchange(false)) return;
    if (tier_worker_.joinable()) tier_worker_.join();
    if (tier_flush_.joinable()) tier_flush_.join();
    FlushTierReads();
}

void Client::FlushTierReads() {
    TierRequest ack;
    ack.op = TierOp::Release;
    for (auto& lane : tier_lanes_) {
        std::lock_guard lock(lane.mutex);
        ack.releases.insert(ack.releases.end(), lane.ids.begin(),
                            lane.ids.end());
        lane.ids.clear();
    }
    while (!ack.releases.empty()) {
        TierRequest part;
        part.op = TierOp::Release;
        size_t n = std::min<size_t>(1024, ack.releases.size());
        auto start = ack.releases.end() - n;
        part.releases.assign(start, ack.releases.end());
        bool ok = false;
        try {
            ok = master_client_.TierAccess(part).has_value();
        } catch (const std::exception& e) {
            LOG(ERROR) << "[NOF-TIER] release: " << e.what();
        }
        if (!ok) {
            auto& lane = tier_lanes_.front();
            std::lock_guard lock(lane.mutex);
            lane.ids.insert(lane.ids.end(), ack.releases.begin(),
                            ack.releases.end());
            return;
        }
        ack.releases.resize(ack.releases.size() - n);
    }
}

tl::expected<TierReply, ErrorCode> Client::TierStatus() {
    return master_client_.TierAccess(TierRequest{});
}

tl::expected<void, ErrorCode> Client::SealTierKey(const std::string& key) {
    TierRequest req;
    req.key = key;
    req.op = TierOp::Seal;
    auto result = master_client_.TierAccess(req);
    if (!result) return tl::unexpected(result.error());
    return {};
}

std::shared_ptr<BufferHandle> Client::TierRead(
    const std::string& key,
    const std::shared_ptr<ClientBufferAllocator>& pool) {
    if (!pool || !transfer_submitter_) return {};
    TierRequest read;
    read.op = TierOp::Read;
    read.key = key;
    auto r = master_client_.TierAccess(read);
    if (!r || r->replicas.size() != 1 || !r->bytes) return {};
    auto acknowledge = [&] {
        auto& lane = tier_lanes_[r->id.second % tier_lanes_.size()];
        std::lock_guard lock(lane.mutex);
        lane.ids.push_back(r->id);
    };
    auto alloc = pool->allocate(r->bytes);
    if (!alloc) {
        acknowledge();
        return {};
    }
    auto buffer = std::make_shared<BufferHandle>(std::move(*alloc));
    std::vector<Slice> slices{{buffer->ptr(), r->bytes}};
    auto future = transfer_submitter_->submit(r->replicas.front(), slices,
                                              TransferRequest::READ,
                                              buffer->ptr(), r->bytes);
    if (!future || future->get() != ErrorCode::OK) {
        Quarantine(std::move(buffer));
        return {};
    }
    // Only the copy owned by this Client escapes. No former source address
    // can be resubmitted by QueryResult, hot-cache or an exported view.
    acknowledge();
    return buffer;
}

tl::expected<void, ErrorCode> Client::TierWrite(
    const std::string& key, const std::vector<Slice>& slices,
    const ReplicateConfig& config) {
    if (config.replica_num != 1 || config.nof_replica_num ||
        config.with_hard_pin || config.with_soft_pin || config.group_ids ||
        !config.vsegment_profile_name.empty() ||
        config.prefer_alloc_in_same_node ||
        !config.preferred_segments.empty() ||
        !config.preferred_segment.empty() ||
        !config.preferred_nof_segments.empty() || !transfer_submitter_ ||
        !replica_transfer_staging_allocator_ || protocol_ == "cxl")
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    TierRequest req;
    req.op = TierOp::BeginWrite;
    req.key = key;
    for (const auto& slice : slices) {
        if (!slice.ptr || !slice.size ||
            slice.size > std::numeric_limits<uint64_t>::max() - req.bytes)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        req.bytes += slice.size;
    }
    if (!req.bytes || req.bytes > replica_transfer_staging_allocator_->size())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    // Own the transfer source even if the caller reuses its buffer after an
    // uncertain completion. The legacy path does not pay this copy.
    auto alloc = replica_transfer_staging_allocator_->allocate(req.bytes);
    if (!alloc) return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    auto staging = std::make_shared<BufferHandle>(std::move(*alloc));
    auto* p = static_cast<char*>(staging->ptr());
    for (const auto& slice : slices) {
        std::memcpy(p, slice.ptr, slice.size);
        p += slice.size;
    }
    auto grant = master_client_.TierAccess(req);
    if (!grant) return tl::unexpected(grant.error());
    if (grant->replicas.size() != 1 || grant->bytes != req.bytes ||
        !grant->replicas.front().is_memory_replica())
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    req.id = grant->id;
    std::vector<Slice> owned{{staging->ptr(), req.bytes}};
    auto f = transfer_submitter_->submit(grant->replicas.front(), owned,
                                         TransferRequest::WRITE);
    if (!f || f->get() != ErrorCode::OK) {
        Quarantine(std::move(staging));
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    req.op = TierOp::CommitWrite;
    auto end = master_client_.TierAccess(req);
    if (!end && (end.error() == ErrorCode::RPC_FAIL ||
                 end.error() == ErrorCode::RPC_TIMEOUT))
        end = master_client_.TierAccess(req);
    if (!end) return tl::unexpected(end.error());
    return {};
}

void Client::RunTierTask(const TierReply& job) {
    // Only one worker is admitted per isolated pool. Serialize unmount with
    // the transfer, without holding mounted_segments_mutex_ during I/O.
    std::lock_guard hold(tier_unmount_mutex_);
    TierRequest end;
    end.id = job.id;
    end.op = TierOp::Cancel;
    auto finish = [&] {
        auto result = master_client_.TierAccess(end);
        if (!result && (result.error() == ErrorCode::RPC_FAIL ||
                        result.error() == ErrorCode::RPC_TIMEOUT))
            result = master_client_.TierAccess(end);
        if (!result)
            LOG(ERROR) << "[NOF-TIER] finish failed: " << result.error();
    };
    if (job.replicas.size() != 2 || !job.bytes || !job.chunk || !job.rate ||
        !job.iops)
        return;
    const bool warm = job.replicas[0].is_memory_replica();
    const auto& mem = job.replicas[warm ? 0 : 1];
    auto disk = job.replicas[warm ? 1 : 0];
    if (!mem.is_memory_replica() || !disk.is_nof_replica()) return;
    const auto& m = mem.get_memory_descriptor().buffer_descriptor;
    auto& s = disk.get_nof_descriptor().buffer_descriptor;
    const auto base = s.buffer_address_;
    bool local = false;
    {
        std::lock_guard lock(mounted_segments_mutex_);
        for (const auto& entry : mounted_segments_) {
            auto& seg = entry.second;
            if (seg.te_endpoint == m.transport_endpoint_ &&
                Within(seg, m.buffer_address_, job.bytes)) {
                local = true;
                break;
            }
        }
    }
    if (!local || m.size_ != job.bytes || s.size_ != job.bytes ||
        job.bytes > UINTPTR_MAX - base ||
        job.bytes > UINTPTR_MAX - m.buffer_address_) {
        LOG(ERROR) << "[NOF-TIER] invalid source or target range";
        finish();
        return;
    }
    auto* data = reinterpret_cast<char*>(m.buffer_address_);
    std::shared_ptr<ClientBufferAllocator> scratch;
    if (!warm) {
        try {
            scratch = ClientBufferAllocator::create(job.chunk, protocol_, false,
                                                    true);
        } catch (const std::exception&) {
            finish();
            return;
        }
    }
    // One in-flight block; verification consumes the same port budget.
    auto submit = [&](void* ptr, size_t bytes, TransferRequest::OpCode op) {
        const auto interval = std::chrono::nanoseconds(
            std::max((1000000000ULL * bytes + job.rate - 1) / job.rate,
                     (1000000000ULL + job.iops - 1) / job.iops));
        std::this_thread::sleep_until(tier_next_io_);
        tier_next_io_ = Clock::now() + interval;
        std::vector<Slice> part{{ptr, bytes}};
        auto future = transfer_submitter_->submit(disk, part, op, ptr, bytes);
        return future && future->get() == ErrorCode::OK;
    };
    CrcChecksum digest;
    for (uint64_t off = 0; off < job.bytes;) {
        if (!tier_running_) {
            finish();
            return;
        }
        const auto bytes = std::min(job.chunk, job.bytes - off);
        s.buffer_address_ = base + off;
        s.size_ = bytes;
        if (!submit(data + off, bytes,
                    warm ? TransferRequest::READ : TransferRequest::WRITE) ||
            (!warm &&
             !submit(scratch->getBase(), bytes, TransferRequest::READ))) {
            if (scratch) Quarantine(std::move(scratch));
            LOG(ERROR) << "[NOF-TIER] device result unknown; grant quarantined";
            return;  // no Cancel: the device might still own both ranges
        }
        if (!warm && std::memcmp(data + off, scratch->getBase(), bytes) != 0) {
            LOG(ERROR) << "[NOF-TIER] readback mismatch at " << off;
            finish();
            return;
        }
        digest.Update(data + off, bytes);
        off += bytes;
    }
    end.checksum = digest.Finalize();
    if (warm && end.checksum != job.checksum) {
        LOG(ERROR) << "[NOF-TIER] refusing corrupted promotion";
        finish();
        return;
    }
    end.op = TierOp::Finish;
    end.bytes = job.bytes;
    finish();
}

}  // namespace mooncake
