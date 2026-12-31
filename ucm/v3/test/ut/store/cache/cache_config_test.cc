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
#include "cache/cache_config.h"
#include <cstddef>
#include <cstdint>
#include <gtest/gtest.h>
#include <limits>
#include <string>
#include "cache/cache_store.h"
#include "status/status.h"
#include "store.h"
#include "type/dict.h"

namespace UC::Store {
namespace {

constexpr std::int64_t kMb = 1048576;

Dict MakeDict(const std::string& omitted = {})
{
    Dict dict;
    if (omitted != "unique_id") {
        dict.Set("unique_id", std::string("0123456789abcdef0123456789abcdef"));
    }
    if (omitted != "llm_role") { dict.Set("llm_role", std::string("worker")); }
    if (omitted != "worker_number") { dict.Set("worker_number", std::int64_t{8}); }
    if (omitted != "worker_index") { dict.Set("worker_index", std::int64_t{0}); }
    if (omitted != "device_id") { dict.Set("device_id", std::int64_t{3}); }
    if (omitted != "block_size") { dict.Set("block_size", kMb); }
    if (omitted != "global_offset") { dict.Set("global_offset", std::int64_t{0}); }
    if (omitted != "separate_deployment") { dict.Set("separate_deployment", true); }
    if (omitted != "cache_block_number") { dict.Set("cache_block_number", std::int64_t{2048}); }
    if (omitted != "cache_replacement_policy") {
        dict.Set("cache_replacement_policy", std::string("lru"));
    }
    if (omitted != "cache_force_huge_page") { dict.Set("cache_force_huge_page", true); }
    if (omitted != "cache_dma_engine") { dict.Set("cache_dma_engine", std::string("naive")); }
    if (omitted != "cache_stream_number") { dict.Set("cache_stream_number", std::int64_t{8}); }
    if (omitted != "cache_tier_batch_size") {
        dict.Set("cache_tier_batch_size", std::int64_t{512});
    }
    if (omitted != "cache_isolation_ms") { dict.Set("cache_isolation_ms", std::int64_t{120000}); }
    if (omitted != "cache_prefetch_window_limit") {
        dict.Set("cache_prefetch_window_limit", std::int64_t{512});
    }
    if (omitted != "cache_load_exclusive_num") {
        dict.Set("cache_load_exclusive_num", std::int64_t{512});
    }
    return dict;
}

Dict MakeRequiredOnlyDict()
{
    Dict dict;
    dict.Set("unique_id", std::string("0123456789abcdef0123456789abcdef"));
    dict.Set("llm_role", std::string("worker"));
    dict.Set("worker_number", std::int64_t{1});
    dict.Set("worker_index", std::int64_t{0});
    dict.Set("device_id", std::int64_t{0});
    dict.Set("block_size", kMb);
    dict.Set("separate_deployment", false);
    dict.Set("cache_block_number", std::int64_t{2048});
    return dict;
}

TEST(CacheConfigTest, FromAcceptsFullConfig)
{
    auto res = CacheConfig::From(MakeDict());
    ASSERT_TRUE(res.HasValue());
    const auto& cfg = res.Value();
    EXPECT_EQ(cfg.uniqueId, "0123456789abcdef0123456789abcdef");
    EXPECT_EQ(cfg.llmRole, "worker");
    EXPECT_EQ(cfg.nWorker, std::size_t{8});
    EXPECT_EQ(cfg.deviceId, 3);
    EXPECT_EQ(cfg.blockSize, std::size_t{kMb});
    EXPECT_EQ(cfg.globalOffset, std::size_t{0});
    EXPECT_TRUE(cfg.separateDeployment);
    EXPECT_EQ(cfg.blockNumber, std::size_t{2048});
    EXPECT_EQ(cfg.replacementPolicy, "lru");
    EXPECT_TRUE(cfg.forceHugePage);
    EXPECT_EQ(cfg.dmaEngine, "naive");
    EXPECT_EQ(cfg.nDmaStream, std::size_t{8});
    EXPECT_EQ(cfg.tierBatchSize, std::size_t{512});
    EXPECT_EQ(cfg.isolationMs, std::size_t{120000});
    EXPECT_EQ(cfg.prefetchWindowLimit, std::size_t{512});
    EXPECT_EQ(cfg.loadExclusiveNum, std::size_t{512});
}

TEST(CacheConfigTest, FromAcceptsAllRoles)
{
    for (const auto* role : {"scheduler", "worker"}) {
        Dict dict = MakeDict();
        dict.Set("llm_role", std::string(role));
        auto res = CacheConfig::From(dict);
        ASSERT_TRUE(res.HasValue()) << role;
        EXPECT_EQ(res.Value().llmRole, role);
    }
}

TEST(CacheConfigTest, FromDerivesTheDefaultPrefetchWindowLimitWithFloor)
{
    /* Absent limit: a quarter of the pool, rounded down. */
    Dict dict = MakeDict("cache_prefetch_window_limit");
    dict.Set("cache_block_number", std::int64_t{341});
    dict.Set("cache_load_exclusive_num", std::int64_t{16}); /* stay under the 341-block pool */
    auto res = CacheConfig::From(dict);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().blockNumber, std::size_t{341});
    EXPECT_EQ(res.Value().prefetchWindowLimit, std::size_t{85});
}

TEST(CacheConfigTest, FromAppliesDefaultsWhenOptionalKeysAbsent)
{
    auto res = CacheConfig::From(MakeRequiredOnlyDict());
    ASSERT_TRUE(res.HasValue());
    const auto& cfg = res.Value();
    EXPECT_EQ(cfg.globalOffset, std::size_t{0});
    EXPECT_FALSE(cfg.separateDeployment);
    EXPECT_EQ(cfg.replacementPolicy, "clock");
    EXPECT_FALSE(cfg.forceHugePage);
    EXPECT_TRUE(cfg.dmaEngine.empty());
    EXPECT_EQ(cfg.nDmaStream, std::size_t{16});
    EXPECT_EQ(cfg.tierBatchSize, std::size_t{1024});
    EXPECT_EQ(cfg.isolationMs, std::size_t{60000});
    EXPECT_EQ(cfg.prefetchWindowLimit, std::size_t{512});
    EXPECT_EQ(cfg.loadExclusiveNum, std::size_t{1024});
}

TEST(CacheConfigTest, FromRejectsMissingRequiredKeys)
{
    for (const auto* key : {"unique_id", "llm_role", "worker_number", "worker_index", "device_id",
                            "block_size", "separate_deployment", "cache_block_number"}) {
        auto res = CacheConfig::From(MakeDict(key));
        ASSERT_FALSE(res.HasValue()) << key;
        EXPECT_EQ(res.Error(), Status::NotFound()) << key;
    }
}

TEST(CacheConfigTest, FromRejectsEmptyUniqueId)
{
    Dict dict = MakeDict();
    dict.Set("unique_id", std::string(""));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsInvalidRole)
{
    Dict dict = MakeDict();
    dict.Set("llm_role", std::string("master"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsNonPositiveWorkerNumber)
{
    Dict dict = MakeDict();
    dict.Set("worker_number", std::int64_t{0});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("worker_number", std::int64_t{-1});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromReadsTheWorkerIndex)
{
    /* Zero is a legal index; any other non-negative value reads as is. */
    Dict dict = MakeDict();
    dict.Set("worker_index", std::int64_t{0});
    auto zero = CacheConfig::From(dict);
    ASSERT_TRUE(zero.HasValue());
    EXPECT_EQ(zero.Value().workerIndex, std::size_t{0});

    dict.Set("worker_index", std::int64_t{3});
    auto read = CacheConfig::From(dict);
    ASSERT_TRUE(read.HasValue());
    EXPECT_EQ(read.Value().workerIndex, std::size_t{3});

    /* Negative is refused. */
    dict.Set("worker_index", std::int64_t{-1});
    EXPECT_FALSE(CacheConfig::From(dict).HasValue());

    /* A value of the wrong type is refused. */
    dict.Set("worker_index", std::string("1"));
    EXPECT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromReadsTheGlobalOffset)
{
    /* The offset reads as is; absence keeps the struct's zero default. */
    Dict dict = MakeDict();
    dict.Set("global_offset", std::int64_t{1024});
    auto read = CacheConfig::From(dict);
    ASSERT_TRUE(read.HasValue());
    EXPECT_EQ(read.Value().globalOffset, std::size_t{1024});

    /* Negative is refused. */
    dict.Set("global_offset", std::int64_t{-1});
    EXPECT_FALSE(CacheConfig::From(dict).HasValue());

    /* A value of the wrong type is refused. */
    dict.Set("global_offset", std::string("1024"));
    EXPECT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromReadsSeparateDeployment)
{
    /* Both flag values read as is. */
    Dict dict = MakeDict();
    dict.Set("separate_deployment", false);
    auto off = CacheConfig::From(dict);
    ASSERT_TRUE(off.HasValue());
    EXPECT_FALSE(off.Value().separateDeployment);

    dict.Set("separate_deployment", true);
    auto on = CacheConfig::From(dict);
    ASSERT_TRUE(on.HasValue());
    EXPECT_TRUE(on.Value().separateDeployment);

    /* A value of the wrong type is refused. */
    dict.Set("separate_deployment", std::int64_t{1});
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsDeviceIdOutOfInt32Range)
{
    Dict dict = MakeDict();
    dict.Set("device_id", std::int64_t{std::numeric_limits<std::int32_t>::max()} + 1);
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("device_id", std::int64_t{std::numeric_limits<std::int32_t>::min()} - 1);
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromRejectsNonPositiveBlockSize)
{
    Dict dict = MakeDict();
    dict.Set("block_size", std::int64_t{0});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("block_size", -kMb);
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromRejectsBadBlockNumber)
{
    /* The pool is sized in blocks directly: zero or negative is refused. */
    Dict dict = MakeDict();
    dict.Set("cache_block_number", std::int64_t{0});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_block_number", std::int64_t{-4});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    /* A value of the wrong type is refused. */
    dict.Set("cache_block_number", std::string("2048"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsPolicyOfWrongType)
{
    Dict dict = MakeDict();
    dict.Set("cache_replacement_policy", std::int64_t{1});
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsEmptyPolicy)
{
    Dict dict = MakeDict();
    dict.Set("cache_replacement_policy", std::string(""));
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromRejectsHugePageFlagOfWrongType)
{
    Dict dict = MakeDict();
    dict.Set("cache_force_huge_page", std::int64_t{1});
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsBadDmaEngine)
{
    /* Absence selects the build's default engine, but an explicit empty
     * string is refused. */
    Dict dict = MakeDict();
    dict.Set("cache_dma_engine", std::string(""));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
    /* A value of the wrong type is refused. */
    dict.Set("cache_dma_engine", std::int64_t{1});
    res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsNonPositiveDmaStreamNumber)
{
    Dict dict = MakeDict();
    dict.Set("cache_stream_number", std::int64_t{0});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_stream_number", std::int64_t{-4});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromRejectsDmaStreamNumberOfWrongType)
{
    Dict dict = MakeDict();
    dict.Set("cache_stream_number", std::string("16"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsBadTierBatchSize)
{
    Dict dict = MakeDict();
    dict.Set("cache_tier_batch_size", std::int64_t{0});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_tier_batch_size", std::int64_t{-4});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_tier_batch_size", std::string("1024"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromRejectsBadIsolationWindow)
{
    /* Negative is refused. */
    Dict dict = MakeDict();
    dict.Set("cache_isolation_ms", std::int64_t{-1});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    /* Past the day ceiling is refused. */
    dict.Set("cache_isolation_ms", std::int64_t{86400001});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    /* A value of the wrong type is refused. */
    dict.Set("cache_isolation_ms", std::string("60000"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromReadsZeroIsolationWindow)
{
    /* Zero is legal: it keeps the immediate recycling. */
    Dict dict = MakeDict();
    dict.Set("cache_isolation_ms", std::int64_t{0});
    auto res = CacheConfig::From(dict);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().isolationMs, std::size_t{0});
}

TEST(CacheConfigTest, FromRejectsBadPrefetchWindowLimit)
{
    /* Below zero and past the pool are refused. */
    Dict dict = MakeDict();
    dict.Set("cache_prefetch_window_limit", std::int64_t{-1});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_prefetch_window_limit", std::int64_t{2049});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    /* A value of the wrong type is refused. */
    dict.Set("cache_prefetch_window_limit", std::string("512"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

TEST(CacheConfigTest, FromReadsThePrefetchWindowLimitEndpoints)
{
    /* Both endpoints are legal: zero disables prefetch, the pool itself is
     * the only ceiling. */
    Dict dict = MakeDict();
    dict.Set("cache_prefetch_window_limit", std::int64_t{0});
    auto off = CacheConfig::From(dict);
    ASSERT_TRUE(off.HasValue());
    EXPECT_EQ(off.Value().prefetchWindowLimit, std::size_t{0});
    dict.Set("cache_prefetch_window_limit", std::int64_t{2048});
    auto full = CacheConfig::From(dict);
    ASSERT_TRUE(full.HasValue());
    EXPECT_EQ(full.Value().prefetchWindowLimit, std::size_t{2048});
}

TEST(CacheConfigTest, FromReadsZeroLoadExclusiveNum)
{
    /* Zero is legal: it keeps every claimable slot open to every path. */
    Dict dict = MakeDict();
    dict.Set("cache_load_exclusive_num", std::int64_t{0});
    auto res = CacheConfig::From(dict);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().loadExclusiveNum, std::size_t{0});
}

TEST(CacheConfigTest, FromRejectsBadLoadExclusiveNum)
{
    /* A negative, mistyped, or pool-overshooting value is refused. */
    Dict dict = MakeDict();
    dict.Set("cache_load_exclusive_num", std::int64_t{-1});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
    dict.Set("cache_load_exclusive_num", std::string("1024"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
    dict.Set("cache_load_exclusive_num", std::int64_t{2049});
    ASSERT_FALSE(CacheConfig::From(dict).HasValue());
}

TEST(CacheConfigTest, FromWiresTheLowerStorePointer)
{
    CacheStore impl;
    Dict dict = MakeDict();
    Store* wired = &impl; /* The assembler stores a Store*, never the derived pointer. */
    dict.Set("__ucm_lower_store__", wired);
    auto res = CacheConfig::From(dict);
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().lower, wired);
}

TEST(CacheConfigTest, FromLeavesLowerStoreNullWhenNotWired)
{
    /* Absent wiring: nothing carried. */
    auto res = CacheConfig::From(MakeDict());
    ASSERT_TRUE(res.HasValue());
    EXPECT_EQ(res.Value().lower, nullptr);
}

TEST(CacheConfigTest, FromRejectsAnIllTypedLowerStore)
{
    Dict dict = MakeDict();
    dict.Set("__ucm_lower_store__", std::string("not a store"));
    auto res = CacheConfig::From(dict);
    ASSERT_FALSE(res.HasValue());
    EXPECT_EQ(res.Error(), Status::InvalidParam());
}

}  // namespace
}  // namespace UC::Store
