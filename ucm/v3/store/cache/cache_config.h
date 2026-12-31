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
#pragma once

#include <cstdint>
#include <string>
#include "status/status.h"
#include "store.h"
#include "type/dict.h"

namespace UC::Store {

struct CacheConfig {
    /** Private configuration */
    Store* lower{nullptr}; /* the pipe's next tier down. */

    /** Common configuration */
    std::string uniqueId;        /* Unique identifier of the current shared domain. */
    std::string llmRole;         /* Role of the LLM inference process. */
    std::size_t nWorker;         /* Number of worker processes in the current shared domain. */
    std::size_t workerIndex{0};  /* Index of this process among the domain's workers. */
    int32_t deviceId;            /* ID of the device this process is affined to. */
    std::size_t blockSize;       /* Size of a fixed-length block, in bytes. */
    std::size_t globalOffset{0}; /* Global offset of the blocks in the shared pool. */
    bool separateDeployment;     /* Whether the LLM engine is deployed separately. */

    /** Cache-specific configuration */
    std::size_t blockNumber;                /* Total number of blocks in the shared cache. */
    std::string replacementPolicy{"clock"}; /* Policy for slot replacement and reuse. */
    bool forceHugePage{false};              /* Whether to force-enable huge pages. */
    std::string dmaEngine{};         /* DMA engine kind name; empty selects the build's default. */
    std::size_t nDmaStream{16};      /* Number of concurrent DMA streams. */
    std::size_t tierBatchSize{1024}; /* Blocks per lower-tier transfer sub-batch. */
    std::size_t isolationMs{60000};  /* Isolation window of a failed fill's slot; 0 disables it. */
    std::size_t prefetchWindowLimit{0}; /* Limit of blocks in a prefetch window. */
    std::size_t loadExclusiveNum{1024}; /* Kept for demand reads. */

    static Expected<CacheConfig> From(const Dict& dict)
    {
        CacheConfig cfg;

        dict.Get("__ucm_lower_store__", cfg.lower, Dict::Optional);

        dict.Get("unique_id", cfg.uniqueId, Dict::NonEmpty);
        dict.Get("llm_role", cfg.llmRole, Dict::In({"scheduler", "worker"}));
        dict.Get("worker_number", cfg.nWorker, Dict::Positive);
        dict.Get("worker_index", cfg.workerIndex, Dict::NonNegative);
        std::int64_t deviceId;
        dict.Get("device_id", deviceId, Dict::Range(INT32_MIN, INT32_MAX));
        cfg.deviceId = static_cast<int32_t>(deviceId);
        dict.Get("block_size", cfg.blockSize, Dict::Positive);
        dict.Get("global_offset", cfg.globalOffset, Dict::Optional, Dict::NonNegative);
        dict.Get("separate_deployment", cfg.separateDeployment);

        dict.Get("cache_block_number", cfg.blockNumber, Dict::Positive);
        dict.Get("cache_replacement_policy", cfg.replacementPolicy, Dict::Optional, Dict::NonEmpty);
        dict.Get("cache_force_huge_page", cfg.forceHugePage, Dict::Optional);
        dict.Get("cache_dma_engine", cfg.dmaEngine, Dict::Optional, Dict::NonEmpty);
        dict.Get("cache_stream_number", cfg.nDmaStream, Dict::Optional, Dict::Positive);
        dict.Get("cache_tier_batch_size", cfg.tierBatchSize, Dict::Optional, Dict::Positive);
        dict.Get("cache_isolation_ms", cfg.isolationMs, Dict::Optional, Dict::Range(0, 86400000));
        cfg.prefetchWindowLimit = static_cast<std::size_t>(cfg.blockNumber * 0.25);
        dict.Get("cache_prefetch_window_limit", cfg.prefetchWindowLimit, Dict::Optional,
                 Dict::Range<std::size_t>(0, cfg.blockNumber));
        dict.Get("cache_load_exclusive_num", cfg.loadExclusiveNum, Dict::Optional,
                 Dict::Range<std::size_t>(0, cfg.blockNumber));

        if (auto s = dict.Result(); s.Failure()) { return s; }

        return cfg;
    }
};

}  // namespace UC::Store
