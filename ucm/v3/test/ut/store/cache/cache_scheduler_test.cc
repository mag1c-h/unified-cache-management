/**
 * MIT License
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * */
#include "cache/cache_scheduler.h"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <thread>
#include <utility>
#include <vector>
#include "cache/cache_codec.h"
#include "status/status.h"
#include "store.h"
#include "type/block.h"

namespace UC::Store {
namespace {

BlockId MakeBlock(std::uint64_t seed)
{
    const std::uint64_t low = seed * 0x9e3779b97f4a7c15ULL + 0x123456789abcdefULL;
    const std::uint64_t high = ~low * 0xff51afd7ed558ccdULL;
    BlockId blockId;
    std::memcpy(blockId.bytes.data(), &low, sizeof(low));
    std::memcpy(blockId.bytes.data() + sizeof(low), &high, sizeof(high));
    return blockId;
}

/* The tier below, recording the window plane's calls it was meant to see. */
class RecordingLower : public Store {
public:
    Status Setup(const Dict&) override { return Status::Ok(); }
    std::vector<std::uint8_t> Lookup(const std::vector<BlockId>& keys) override
    {
        return std::vector<std::uint8_t>(keys.size(), 0);
    }
    std::vector<std::uint8_t> LookupOnPrefix(const std::vector<BlockId>& keys) override
    {
        return std::vector<std::uint8_t>(keys.size(), 0);
    }
    void Touch(const std::vector<BlockId>&) override {}
    Status PreLoad(const std::vector<BlockId>& keys) override
    {
        for (const auto& key : keys) { preLoaded_.push_back(key); }
        return refusePreLoad_ ? Status::Retry("lower store test refusal") : Status::Ok();
    }
    void PostLoad(const std::vector<BlockId>& keys, bool success) override
    {
        for (const auto& key : keys) { postLoaded_.emplace_back(key, success); }
    }
    std::vector<BlockId> PreDump(const std::vector<BlockId>&) override { return {}; }
    void PostDump(const std::vector<BlockId>&, bool) override {}
    Status Load(std::uint64_t, std::vector<BlockId>, std::vector<BlockPayload>,
                JobResource) override
    {
        return Status::Ok();
    }
    Status Dump(std::uint64_t, std::vector<BlockId>, std::vector<BlockPayload>,
                JobResource) override
    {
        return Status::Ok();
    }
    std::vector<std::pair<std::uint64_t, bool>> GetFinished() override { return {}; }
    Status Wait(std::uint64_t) override { return Status::Ok(); }

    std::vector<BlockId> preLoaded_;
    std::vector<std::pair<BlockId, bool>> postLoaded_;
    bool refusePreLoad_{false};
};

/* The flat topology under test: the scheduler alone over a recording lower. */
class CacheSchedulerTest : public ::testing::Test {
protected:
    void SetUpWith(std::size_t blockNumber, std::size_t isolationMs = 0)
    {
        CacheConfig config;
        config.lower = &lower_;
        config.blockNumber = blockNumber;
        config.replacementPolicy = "clock";
        config.isolationMs = isolationMs;
        ASSERT_EQ(scheduler_.Setup(config), Status::Ok());
    }

    /* Decodes one grant of a plan; asserts it exists first. */
    void DecodeAt(const JobPlan& plan, std::size_t index, std::uint32_t& slot, bool& ready,
                  bool& claim, std::uint8_t& version)
    {
        ASSERT_LT(index, plan.grants.size());
        CacheCodec::DecodeGrant(plan.grants[index], slot, ready, claim, version);
    }

    RecordingLower lower_;
    CacheScheduler scheduler_;
};

/* The whole grant-to-conclusion pairing on one block: the miss reserves with
 * a claim grant and opens one window below, the conclusion publishes it and
 * closes that window, and a later grant over the published block is a plain
 * hit that neither opens nor closes anything below. */
TEST_F(CacheSchedulerTest, MissConcludesThroughPublishAndHit)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(1);

    auto grant = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(grant.HasValue());
    EXPECT_EQ(grant.Value().keys, std::vector<BlockId>({key}));
    std::uint32_t slot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(grant.Value(), 0, slot, ready, claim, version);
    EXPECT_FALSE(ready);
    EXPECT_TRUE(claim);
    EXPECT_EQ(version, 1);
    EXPECT_EQ(lower_.preLoaded_, std::vector<BlockId>({key}));
    EXPECT_TRUE(lower_.postLoaded_.empty());

    scheduler_.PostLoad({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
    EXPECT_EQ(lower_.postLoaded_, (std::vector<std::pair<BlockId, bool>>{
                                      {key, true}
    }));

    auto hit = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(hit.HasValue());
    DecodeAt(hit.Value(), 0, slot, ready, claim, version);
    EXPECT_TRUE(ready);
    EXPECT_FALSE(claim);
    EXPECT_EQ(version, 1);
    scheduler_.PostLoad({key}, true);
    // The hit window opened nothing below, so closing it concludes nothing.
    EXPECT_EQ(lower_.preLoaded_.size(), std::size_t{1});
    EXPECT_EQ(lower_.postLoaded_.size(), std::size_t{1});

    // A stray conclusion without an open window is absorbed, not applied.
    scheduler_.PostLoad({MakeBlock(98)}, true);
    scheduler_.PostLoad({key}, true);
    EXPECT_EQ(lower_.postLoaded_.size(), std::size_t{1});
}

/* A failed fill frees its reservation and hands the slot back whole: the
 * block reads as missing, the lower window closes with the failure, and the
 * freed slot leaves the free list for the next grant. */
TEST_F(CacheSchedulerTest, FailedFillFreesTheReservation)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(2);

    auto grant = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(grant.HasValue());
    scheduler_.PostLoad({key}, false);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{0});
    EXPECT_EQ(lower_.postLoaded_, (std::vector<std::pair<BlockId, bool>>{
                                      {key, false}
    }));

    auto retry = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(retry.HasValue());
}

/* A second grant over an in-flight reservation joins it: the fill is
 * forwarded below exactly once, and only the last window's conclusion
 * publishes the block and closes the lower window. */
TEST_F(CacheSchedulerTest, JoinerConcludesOnTheLastWindow)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(3);

    auto owner = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(owner.HasValue());
    auto joiner = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(joiner.HasValue());
    std::uint32_t ownerSlot = 0;
    std::uint32_t joinerSlot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(owner.Value(), 0, ownerSlot, ready, claim, version);
    EXPECT_TRUE(claim);
    DecodeAt(joiner.Value(), 0, joinerSlot, ready, claim, version);
    EXPECT_EQ(joinerSlot, ownerSlot);
    EXPECT_FALSE(ready);
    EXPECT_FALSE(claim);
    EXPECT_EQ(lower_.preLoaded_, std::vector<BlockId>({key}));

    scheduler_.PostLoad({key}, true);  // the owner's window closes
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{0});
    scheduler_.PostLoad({key}, true);  // the joiner's closes: the last one concludes
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
    EXPECT_EQ(lower_.postLoaded_, (std::vector<std::pair<BlockId, bool>>{
                                      {key, true}
    }));
}

/* A one-slot pool cannot take a second miss: the grant fails, and the unwind
 * restores the pool as if the call never happened -- nothing stayed
 * reserved, nothing was forwarded below, and the freed slot serves a retry.
 * This is also the PushFree round trip: Setup's pushes must survive the
 * queue's empty-to-empty cycle. */
TEST_F(CacheSchedulerTest, FailedGrantUnwindsItsOwnWindows)
{
    SetUpWith(1);
    const BlockId first = MakeBlock(4);
    const BlockId second = MakeBlock(5);

    auto grant = scheduler_.PreLoadGrant({first, second});
    ASSERT_FALSE(grant.HasValue());
    EXPECT_EQ(grant.Error(), Status::Retry());
    EXPECT_EQ(scheduler_.Lookup({first}), std::vector<std::uint8_t>{0});
    EXPECT_TRUE(lower_.preLoaded_.empty());
    EXPECT_TRUE(lower_.postLoaded_.empty());

    auto retry = scheduler_.PreLoadGrant({first});
    ASSERT_TRUE(retry.HasValue());
    scheduler_.PostLoad({first}, true);
    EXPECT_EQ(scheduler_.Lookup({first}), std::vector<std::uint8_t>{1});
}

/* The lower's refusal unwinds the reservations the batch already opened: no
 * lower window was opened, so none is concluded, and the pool reads as if
 * the grant never left. */
TEST_F(CacheSchedulerTest, RefusedLowerPreLoadUnwindsTheReservations)
{
    SetUpWith(2);
    const BlockId key = MakeBlock(6);

    lower_.refusePreLoad_ = true;
    auto grant = scheduler_.PreLoadGrant({key});
    ASSERT_FALSE(grant.HasValue());
    EXPECT_EQ(grant.Error(), Status::Retry());
    EXPECT_EQ(lower_.preLoaded_, std::vector<BlockId>({key}));
    EXPECT_TRUE(lower_.postLoaded_.empty());

    lower_.refusePreLoad_ = false;
    auto retry = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(retry.HasValue());
    scheduler_.PostLoad({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* A full pool recycles a published slot through the policy: the victim's
 * mapping leaves with it, the new miss takes the slot, and the old block
 * reads as a miss again. */
TEST_F(CacheSchedulerTest, FullPoolRecyclesThePublishedSlot)
{
    SetUpWith(1);
    const BlockId resident = MakeBlock(7);
    const BlockId newcomer = MakeBlock(8);

    auto first = scheduler_.PreLoadGrant({resident});
    ASSERT_TRUE(first.HasValue());
    scheduler_.PostLoad({resident}, true);
    EXPECT_EQ(scheduler_.Lookup({resident}), std::vector<std::uint8_t>{1});

    auto second = scheduler_.PreLoadGrant({newcomer});
    ASSERT_TRUE(second.HasValue());
    std::uint32_t slot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(second.Value(), 0, slot, ready, claim, version);
    EXPECT_EQ(version, 2);
    EXPECT_EQ(scheduler_.Lookup({resident}), std::vector<std::uint8_t>{0});
    scheduler_.PostLoad({newcomer}, true);
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{1});
}

/* The same key twice in one batch self-folds into reserve-then-join: the
 * fill is forwarded below once, and both windows conclude on one
 * PostLoad over the duplicated key list. */
TEST_F(CacheSchedulerTest, DuplicateKeysBalanceTheirWindows)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(9);

    auto grant = scheduler_.PreLoadGrant({key, key});
    ASSERT_TRUE(grant.HasValue());
    EXPECT_EQ(grant.Value().keys, std::vector<BlockId>({key, key}));
    EXPECT_EQ(lower_.preLoaded_, std::vector<BlockId>({key}));

    scheduler_.PostLoad({key, key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
    EXPECT_EQ(lower_.postLoaded_, (std::vector<std::pair<BlockId, bool>>{
                                      {key, true}
    }));
}

/* A failed fill's slot is withheld, not freed: with the free list empty and
 * nothing evictable, the next grant must fail rather than hand it out. */
TEST_F(CacheSchedulerTest, FailedFillWithholdsTheSlot)
{
    SetUpWith(1, 60000);
    const BlockId failed = MakeBlock(10);
    const BlockId newcomer = MakeBlock(11);

    auto grant = scheduler_.PreLoadGrant({failed});
    ASSERT_TRUE(grant.HasValue());
    scheduler_.PostLoad({failed}, false);

    auto retry = scheduler_.PreLoadGrant({newcomer});
    ASSERT_FALSE(retry.HasValue());
    EXPECT_EQ(retry.Error(), Status::Retry());
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{0});
}

/* A withheld slot returns to allocation once its window expires: the grant
 * that failed before the deadline succeeds after it. */
TEST_F(CacheSchedulerTest, ExpiredQuarantineIsRecycled)
{
    SetUpWith(1, 100);
    const BlockId failed = MakeBlock(12);
    const BlockId newcomer = MakeBlock(13);

    auto grant = scheduler_.PreLoadGrant({failed});
    ASSERT_TRUE(grant.HasValue());
    scheduler_.PostLoad({failed}, false);

    auto held = scheduler_.PreLoadGrant({newcomer});
    ASSERT_FALSE(held.HasValue());

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto recycled = scheduler_.PreLoadGrant({newcomer});
    ASSERT_TRUE(recycled.HasValue());
    std::uint32_t slot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(recycled.Value(), 0, slot, ready, claim, version);
    EXPECT_EQ(version, 2);
    scheduler_.PostLoad({newcomer}, true);
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{1});
}

/* A reverted grant dispatched no fill: its slot frees at once, even behind
 * a wide isolation window. */
TEST_F(CacheSchedulerTest, RevertedGrantDoesNotWithhold)
{
    SetUpWith(1, 60000);
    const BlockId first = MakeBlock(14);
    const BlockId second = MakeBlock(15);
    const BlockId newcomer = MakeBlock(16);

    auto grant = scheduler_.PreLoadGrant({first, second});
    ASSERT_FALSE(grant.HasValue());

    auto retry = scheduler_.PreLoadGrant({newcomer});
    ASSERT_TRUE(retry.HasValue());
    scheduler_.PostLoad({newcomer}, true);
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{1});
}

/* A zero isolation window disables the withholding: the failed fill's slot
 * is back on the free list at once. */
TEST_F(CacheSchedulerTest, ZeroIsolationFreesImmediately)
{
    SetUpWith(1, 0);
    const BlockId failed = MakeBlock(17);
    const BlockId newcomer = MakeBlock(18);

    auto grant = scheduler_.PreLoadGrant({failed});
    ASSERT_TRUE(grant.HasValue());
    scheduler_.PostLoad({failed}, false);

    auto retry = scheduler_.PreLoadGrant({newcomer});
    ASSERT_TRUE(retry.HasValue());
    scheduler_.PostLoad({newcomer}, true);
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{1});
}

/* A dump window reserves with a claim grant, publishes on the successful
 * conclusion, and absorbs a stray duplicate conclusion. */
TEST_F(CacheSchedulerTest, ADumpWindowPublishesOnConclusion)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(19);

    auto plan = scheduler_.PreDumpGrant({key});
    EXPECT_EQ(plan.keys, std::vector<BlockId>({key}));
    std::uint32_t slot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(plan, 0, slot, ready, claim, version);
    EXPECT_FALSE(ready);
    EXPECT_TRUE(claim);
    EXPECT_EQ(version, 1);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{0});

    scheduler_.PostDump({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
    // The stray conclusion is absorbed, not applied twice.
    scheduler_.PostDump({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* A failed dump returns its reservation whole: the block reads as
 * missing and the freed slot serves a retry at once. */
TEST_F(CacheSchedulerTest, FailedDumpHandsTheSlotBackWhole)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(20);

    auto plan = scheduler_.PreDumpGrant({key});
    EXPECT_EQ(plan.keys, std::vector<BlockId>({key}));
    scheduler_.PostDump({key}, false);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{0});

    auto retry = scheduler_.PreDumpGrant({key});
    EXPECT_EQ(retry.keys, std::vector<BlockId>({key}));
    scheduler_.PostDump(retry.keys, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* A failed dump withholds its slot like a failed fill: with the free list
 * empty and nothing evictable, the next grant reads the pool as full. */
TEST_F(CacheSchedulerTest, FailedDumpWithholdsTheSlotUnderIsolation)
{
    SetUpWith(1, 60000);
    const BlockId failed = MakeBlock(21);
    const BlockId newcomer = MakeBlock(22);

    auto plan = scheduler_.PreDumpGrant({failed});
    EXPECT_EQ(plan.keys, std::vector<BlockId>({failed}));
    scheduler_.PostDump({failed}, false);

    auto retry = scheduler_.PreDumpGrant({newcomer});
    EXPECT_TRUE(retry.keys.empty());
    EXPECT_EQ(scheduler_.Lookup({newcomer}), std::vector<std::uint8_t>{0});
}

/* A published block needs no second dump: the plan comes back empty and
 * the block stays readable. */
TEST_F(CacheSchedulerTest, RedumpOfAPublishedBlockIsSkipped)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(23);

    auto first = scheduler_.PreDumpGrant({key});
    EXPECT_EQ(first.keys, std::vector<BlockId>({key}));
    scheduler_.PostDump({key}, true);

    auto second = scheduler_.PreDumpGrant({key});
    EXPECT_TRUE(second.keys.empty());
    EXPECT_TRUE(second.grants.empty());
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* An in-batch duplicate folds into the first reservation and a later
 * batch joins nothing: one dump window, one conclusion, one publish. */
TEST_F(CacheSchedulerTest, DumpDeduplicatesWithinAndAcrossBatches)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(24);

    auto plan = scheduler_.PreDumpGrant({key, key});
    EXPECT_EQ(plan.keys, std::vector<BlockId>({key}));
    auto concurrent = scheduler_.PreDumpGrant({key});
    EXPECT_TRUE(concurrent.keys.empty());

    scheduler_.PostDump({key, key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* A dump accepts what the pool can hold: the first miss recycles the
 * published victim, the second finds nothing left and is skipped. */
TEST_F(CacheSchedulerTest, DumpAcceptsWhatThePoolCanHold)
{
    SetUpWith(1);
    const BlockId resident = MakeBlock(25);
    const BlockId first = MakeBlock(26);
    const BlockId second = MakeBlock(27);

    auto setup = scheduler_.PreDumpGrant({resident});
    EXPECT_EQ(setup.keys, std::vector<BlockId>({resident}));
    scheduler_.PostDump({resident}, true);

    auto plan = scheduler_.PreDumpGrant({first, second});
    EXPECT_EQ(plan.keys, std::vector<BlockId>({first}));
    scheduler_.PostDump(plan.keys, true);
    EXPECT_EQ(scheduler_.Lookup({first}), std::vector<std::uint8_t>{1});
    EXPECT_EQ(scheduler_.Lookup({resident}), std::vector<std::uint8_t>{0});
    EXPECT_EQ(scheduler_.Lookup({second}), std::vector<std::uint8_t>{0});
}

/* A read cannot join an in-flight dump: the load is refused as retriable,
 * nothing is forwarded below, and the hit lands once the dump concludes. */
TEST_F(CacheSchedulerTest, ALoadWaitsWhileTheDumpIsInFlight)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(28);

    scheduler_.PreDumpGrant({key});

    auto load = scheduler_.PreLoadGrant({key});
    ASSERT_FALSE(load.HasValue());
    EXPECT_EQ(load.Error(), Status::Retry());
    EXPECT_TRUE(lower_.preLoaded_.empty());

    scheduler_.PostDump({key}, true);
    auto hit = scheduler_.PreLoadGrant({key});
    ASSERT_TRUE(hit.HasValue());
    std::uint32_t slot = 0;
    bool ready = false;
    bool claim = false;
    std::uint8_t version = 0;
    DecodeAt(hit.Value(), 0, slot, ready, claim, version);
    EXPECT_TRUE(ready);
    EXPECT_FALSE(claim);
    EXPECT_EQ(version, 1);
    scheduler_.PostLoad({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{1});
}

/* A mispaired conclusion strands the slot: the wrong Post ate the dump's
 * window, the right Post can only absorb it, and the strand is logged for
 * diagnosis instead of crashing or publishing. */
TEST_F(CacheSchedulerTest, AMispairedConclusionStrandsTheSlotDiagnosably)
{
    SetUpWith(4);
    const BlockId key = MakeBlock(29);

    scheduler_.PreDumpGrant({key});
    // The pairing discipline breaks: a load's conclusion eats the dump's
    // only window.
    scheduler_.PostLoad({key}, true);
    EXPECT_TRUE(lower_.postLoaded_.empty());
    // The dump's own conclusion arrives after the fact: it is absorbed,
    // and the slot stays stranded rather than half-published.
    scheduler_.PostDump({key}, true);
    EXPECT_EQ(scheduler_.Lookup({key}), std::vector<std::uint8_t>{0});
    // The stranded key is still mapped: a fresh dump cannot rescue it.
    auto again = scheduler_.PreDumpGrant({key});
    EXPECT_TRUE(again.keys.empty());
}

}  // namespace
}  // namespace UC::Store
