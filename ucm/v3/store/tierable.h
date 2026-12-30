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

#include <vector>
#include "status/status.h"
#include "store.h"
#include "type/block.h"

namespace UC::Store {

class Tierable {
public:
    virtual ~Tierable() = default;

    // -------------------------------------------------------------------------------
    // query plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Checks the specified keys against this tier and the one below.
     * @param keys The keys to check for existence.
     * @return A pair of vectors of uint8_t(1/0) values: the first marks the
     *         hits of this tier; the second marks the misses of this tier
     *         that hit in the lower one. Every marked key is directly
     *         readable, and the second mask's are also prefetchable into
     *         this tier.
     */
    virtual std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThrough(
        const std::vector<BlockId>& keys) = 0;

    /**
     * @brief Checks readable hits in order through both tiers.
     * @param keys The keys to check for hits.
     * @return A pair of vectors of uint8_t(1/0) values: the same two masks
     *         as LookupThrough, truncated to the leading run of directly
     *         readable hits -- the first key neither tier holds and
     *         everything after it is 0 in both.
     */
    virtual std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThroughOnPrefix(
        const std::vector<BlockId>& keys) = 0;

    // -------------------------------------------------------------------------------
    // window plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Prepares a prefetch operation for the specified keys.
     * @param keys The keys to prefetch.
     * @return On success, the keys that were windowed for prefetch; a status on
     *         failure -- the whole operation is then abandoned.
     */
    virtual Expected<std::vector<BlockId>> PrePrefetch(const std::vector<BlockId>& keys) = 0;

    /**
     * @brief Completes a prefetch operation for the specified keys.
     * @param keys The keys that were prefetched.
     * @param success Whether the prefetch operation was successful.
     */
    virtual void PostPrefetch(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Prepares an offload operation.
     * @return The keys that were windowed for offload. An empty set means
     *         nothing is offloadable; failures also surface as an empty set.
     */
    virtual std::vector<BlockId> PreOffload() = 0;

    /**
     * @brief Completes an offload operation for the specified keys.
     * @param keys The keys that were offloaded.
     * @param success Whether the offload operation was successful.
     */
    virtual void PostOffload(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Prepares a grant prefetch plan for the specified keys.
     * @param keys The keys to be granted.
     * @return On success, the windowed keys; a status on failure.
     */
    virtual Expected<JobPlan> PrePrefetchGrant(const std::vector<BlockId>& keys)
    {
        auto windowed = PrePrefetch(keys);
        if (!windowed) { return windowed.Error(); }
        return JobPlan{std::move(windowed.Value()), {}};
    }

    /**
     * @brief Prepares a grant offload plan.
     * @return The windowed keys.
     */
    virtual JobPlan PreOffloadGrant() { return JobPlan{std::move(PreOffload()), {}}; }

    // -------------------------------------------------------------------------------
    // data plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Submits an asynchronous prefetch job.
     * @param jobId The ID of the job.
     * @param keys The keys to prefetch.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status Prefetch(std::uint64_t jobId, std::vector<BlockId> keys,
                            JobResource resource) = 0;

    /**
     * @brief Submits an asynchronous offload job.
     * @param jobId The ID of the job.
     * @param keys The keys to offload.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status Offload(std::uint64_t jobId, std::vector<BlockId> keys,
                           JobResource resource) = 0;

    /**
     * @brief Submits an asynchronous prefetch job by grant plan.
     * @param jobId The ID of the job.
     * @param plan The grant plan for the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status PrefetchGrant(std::uint64_t jobId, JobPlan plan, JobResource resource)
    {
        return Prefetch(jobId, std::move(plan.keys), std::move(resource));
    }

    /**
     * @brief Submits an asynchronous offload job by grant plan.
     * @param jobId The ID of the job.
     * @param plan The grant plan for the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status OffloadGrant(std::uint64_t jobId, JobPlan plan, JobResource resource)
    {
        return Offload(jobId, std::move(plan.keys), std::move(resource));
    }
};

}  // namespace UC::Store
