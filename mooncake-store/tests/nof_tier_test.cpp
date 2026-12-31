#include <gtest/gtest.h>
#include <thread>
#include "allocator.h"
#include "io_pattern/nof_tier.h"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

class NofTierTest : public ::testing::Test {
   protected:
    UUID owner{1, 2};
    std::shared_ptr<OffsetBufferAllocator> mem =
        std::make_shared<OffsetBufferAllocator>("mem", 0x10000000, 64 << 20,
                                                "owner");
    std::shared_ptr<OffsetBufferAllocator> disk =
        std::make_shared<OffsetBufferAllocator>("ssd", 0x20000000, 64 << 20,
                                                "disk", ReplicaType::NOF_SSD);
    io_pattern::PolicyContext ctx;
    std::unique_ptr<NofTier> tier;

    void SetUp() override {
        NofTierConfig cfg;
        cfg.mode = NofTierConfig::Mode::Full;
        cfg.prefix = "tier:";
        cfg.tenant = "default";
        cfg.cooldown_ms = cfg.idle_ms = 0;
        tier = std::make_unique<NofTier>(
            cfg,
            [this](bool ssd, uint64_t bytes) -> NofTier::Permit {
                auto buffer = (ssd ? disk : mem)->allocate(bytes);
                if (!buffer) return {};
                return std::make_shared<Replica>(
                    std::move(buffer), ReplicaStatus::PROCESSING,
                    ssd ? ReplicaType::NOF_SSD : ReplicaType::MEMORY);
            },
            [this](const UUID& id) { return id == owner; }, [](auto&&...) {});
        io_pattern::KeyMetrics k;
        k.object.key = "tier:a";
        io_pattern::KeyPattern p;
        p.object = k.object;
        ctx.snapshot.keys.push_back(k);
        ctx.analysis.keys.push_back(p);
        ctx.BuildIndexes();
    }

    auto Call(TierOp op, UUID id = {}) {
        TierRequest r;
        r.op = op;
        r.id = id;
        r.bytes = 4096;
        r.key = "tier:a";
        return tier->Handle(owner, "default", r);
    }
    void Write() {
        auto w = Call(TierOp::BeginWrite);
        ASSERT_TRUE(w);
        ASSERT_TRUE(Call(TierOp::CommitWrite, w->id));
        ASSERT_TRUE(Call(TierOp::CommitWrite, w->id));
    }
};

TEST_F(NofTierTest, PressureBeforeCopyAndReadDrain) {
    ASSERT_NO_FATAL_FAILURE(Write());
    auto read = Call(TierOp::Read);
    ASSERT_TRUE(read);
    tier->Plan(ctx, .95, .1, false);
    auto job = Call(TierOp::Poll);
    ASSERT_TRUE(job);
    ASSERT_EQ(job->replicas.size(), 2u);
    EXPECT_TRUE(job->replicas.front().is_nof_replica());
    ASSERT_TRUE(Call(TierOp::Finish, job->id));
    std::this_thread::sleep_for(270ms);
    tier->Plan(ctx, .95, .1, false);
    auto after = Call(TierOp::Read);
    ASSERT_TRUE(after);
    ASSERT_EQ(after->replicas.size(), 1u);
    EXPECT_TRUE(after->replicas.front().is_nof_replica());
    ASSERT_TRUE(Call(TierOp::Remove));
    TierRequest ack;
    ack.op = TierOp::Release;
    ack.releases = {read->id, after->id};
    ASSERT_TRUE(tier->Handle(UUID{5, 6}, "default", ack));
    EXPECT_GT(mem->size(), 0u);
    EXPECT_GT(disk->size(), 0u);
    ASSERT_TRUE(tier->Handle(owner, "default", ack));
    EXPECT_EQ(mem->size(), 0u);
    EXPECT_EQ(disk->size(), 0u);
}

TEST_F(NofTierTest, ReplacementInvalidatesCopy) {
    ASSERT_NO_FATAL_FAILURE(Write());
    tier->Plan(ctx, .25, .1, false);
    auto job = Call(TierOp::Poll);
    ASSERT_TRUE(job);
    ASSERT_EQ(job->replicas.size(), 2u);
    ASSERT_NO_FATAL_FAILURE(Write());
    EXPECT_FALSE(Call(TierOp::Finish, job->id));
    EXPECT_EQ(disk->size(), 0u);
    EXPECT_GT(mem->size(), 0u);
    ASSERT_TRUE(Call(TierOp::Remove));
    EXPECT_EQ(mem->size(), 0u);
}
}  // namespace
}  // namespace mooncake
