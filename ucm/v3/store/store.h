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

#include <array>
#include <cstddef>
#include <vector>
#include "export/export.h"
#include "status/status.h"
#include "type/block.h"
#include "type/dict.h"

namespace UC::Store {

class Tierable;

struct Grant {
    std::array<std::byte, 16> bytes{};
};

struct JobPlan {
    // The keys to be granted or revoked.
    std::vector<BlockId> keys;
    // Addressing credentials, one per key when present. Empty means the plan
    // carries no credentials and the job rides the plain data plane.
    std::vector<Grant> grants;
};

struct JobResource {
    // Optional: brief description of the job for logging/debugging.
    std::string brief;
    // Optional: prerequisite handle the stream waits on before starting the job.
    std::uintptr_t prerequisite{0};
};

class UC_EXPORT Store {
public:
    virtual ~Store() = default;

    /**
     * @brief Configures and initializes the store.
     * @param config Configuration parameters.
     * @note This method must be called before any other methods.
     */
    virtual Status Setup(const Dict& config) = 0;

    // -------------------------------------------------------------------------------
    // query plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Checks if the store contains the specified keys.
     * @param keys The keys to check for existence in the store.
     * @return A pair:
     *       - A vector of uint8_t(1/0) values indicating the existence of each key.
     *       - A boolean indicating whether the blocks need to be prefetched.
     */
    virtual std::pair<std::vector<std::uint8_t>, bool> Lookup(const std::vector<BlockId>& keys) = 0;

    /**
     * @brief Checks block hits in order.
     * @param keys The keys to check for hits.
     * @return A pair:
     *       - An int64_t indicating the largest index of consecutive hits, -1 if none.
     *       - A boolean indicating whether the blocks need to be prefetched.
     */
    virtual std::pair<std::int64_t, bool> LookupOnPrefix(const std::vector<std::uint8_t>& keys) = 0;

    /**
     * @brief Finds the deepest hit in the given keys.
     * @param keys The keys to check for hits.
     * @return A pair:
     *       - An int64_t indicating the largest index among the hits, with no consecutive
     *         requirement, -1 if none.
     *       - A boolean indicating whether the blocks need to be prefetched.
     */
    virtual std::pair<std::int64_t, bool> LookupOnReverse(
        const std::vector<std::uint8_t>& keys) = 0;

    /**
     * @brief Refreshes the recency of the specified keys.
     * @param keys The keys to refresh.
     */
    virtual void Touch(const std::vector<BlockId>& keys) = 0;

    // -------------------------------------------------------------------------------
    // window plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Prepares a load operation for the specified keys.
     * @param keys The keys to load.
     */
    virtual Status PreLoad(const std::vector<BlockId>& keys) = 0;

    /**
     * @brief Completes a load operation for the specified keys.
     * @param keys The keys that were loaded.
     * @param success Whether the load operation was successful.
     */
    virtual void PostLoad(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Prepares a dump operation for the specified keys.
     * @param keys The keys to dump.
     * @return A vector of BlockId representing the keys that are ready to be dumped.
     */
    virtual std::vector<BlockId> PreDump(const std::vector<BlockId>& keys) = 0;

    /**
     * @brief Completes a dump operation for the specified keys.
     * @param keys The keys that were dumped.
     * @param success Whether the dump operation was successful.
     */
    virtual void PostDump(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Prepares a grant load plan for the specified keys.
     * @param keys The keys to be granted.
     * @return The plan on success; the status on failure.
     */
    virtual Expected<JobPlan> PreLoadGrant(const std::vector<BlockId>& keys)
    {
        auto s = PreLoad(keys);
        if (s.Failure()) { return s; }
        return JobPlan{keys, {}};
    }

    /**
     * @brief Prepares a grant dump plan for the specified keys.
     * @param keys The keys to be revoked.
     * @return A JobPlan containing the accepted keys.
     */
    virtual JobPlan PreDumpGrant(const std::vector<BlockId>& keys)
    {
        auto accepted = PreDump(keys);
        return JobPlan{std::move(accepted), {}};
    }

    // -------------------------------------------------------------------------------
    // data plane
    // -------------------------------------------------------------------------------

    /**
     * @brief Submits an asynchronous load job.
     * @param jobId The ID of the job.
     * @param keys The keys to load.
     * @param payloads The payloads corresponding to the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status Load(std::uint64_t jobId, std::vector<BlockId> keys,
                        std::vector<BlockPayload> payloads, JobResource resource) = 0;

    /**
     * @brief Submits an asynchronous dump job.
     * @param jobId The ID of the job.
     * @param keys The keys to dump.
     * @param payloads The payloads corresponding to the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status Dump(std::uint64_t jobId, std::vector<BlockId> keys,
                        std::vector<BlockPayload> payloads, JobResource resource) = 0;

    /**
     * @brief Submits an asynchronous load job by grant plan.
     * @param jobId The ID of the job.
     * @param plan The grant plan for the keys.
     * @param payloads The payloads corresponding to the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status LoadGrant(std::uint64_t jobId, JobPlan plan, std::vector<BlockPayload> payloads,
                             JobResource resource)
    {
        return Load(jobId, std::move(plan.keys), std::move(payloads), std::move(resource));
    }

    /**
     * @brief Submits an asynchronous dump job by grant plan.
     * @param jobId The ID of the job.
     * @param plan The grant plan for the keys.
     * @param payloads The payloads corresponding to the keys.
     * @param resource The resources of the job.
     * @return Whether the job was accepted.
     */
    virtual Status DumpGrant(std::uint64_t jobId, JobPlan plan, std::vector<BlockPayload> payloads,
                             JobResource resource)
    {
        return Dump(jobId, std::move(plan.keys), std::move(payloads), std::move(resource));
    }

    /**
     * @brief Fetches the jobs completed since the last call.
     * @return One pair per completed job: (jobId, succeeded).
     */
    virtual std::vector<std::pair<std::uint64_t, bool>> GetFinished() = 0;

    /**
     * @brief Blocks until the specified job completes.
     * @param jobId The ID of the job to wait for.
     */
    virtual Status Wait(std::uint64_t jobId) = 0;

    // -------------------------------------------------------------------------------
    // extension plane
    // -------------------------------------------------------------------------------

    /** @brief The tiering capability view; null when this Store has none. */
    virtual Tierable* AsTierable() { return nullptr; }
};

}  // namespace UC::Store
