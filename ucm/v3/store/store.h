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
#include <cstdint>
#include <string>
#include <utility>
#include <vector>
#include "export/export.h"
#include "status/status.h"
#include "type/block.h"
#include "type/dict.h"

namespace UC::Store {

/**
 * @brief Store-issued opaque addressing credential; the layout belongs
 *        to the issuing store.
 */
struct Grant {
    std::array<std::byte, 16> bytes{};
};

static_assert(sizeof(Grant) == 16);

/**
 * @brief The keys a Prepare* accepted, with the grants addressing them:
 *        grants is empty or exactly as long as keys, entry i addressing
 *        key i.
 */
struct JobPlan {
    /** The accepted subset of the request. */
    std::vector<BlockId> keys;
    /** Addressing credentials, one per key. */
    std::vector<Grant> grants;
};

/**
 * @brief The endpoints of one movement, and what it waits on.
 */
struct Movement {
    // Endpoints to move; payloads[i] corresponds to plan.keys[i] (same length).
    std::vector<BlockPayload> payloads;
    // Optional: short human-readable description of the job.
    std::string description;
    // Optional: prerequisite handle the stream waits on before the movement; 0 when the job
    // has no prerequisite.
    std::uintptr_t prerequisiteHandle{0};
};

/**
 * @brief Abstract storage interface for KV cache blocks.
 */
class UC_EXPORT Store {
public:
    virtual ~Store() = default;

    /**
     * @brief Configures and initializes this Store.
     * @param config Configuration parameters.
     */
    virtual Status Setup(const Dict& config) = 0;

    // ------------------------------------------------------------------
    // query plane
    // ------------------------------------------------------------------

    /**
     * @brief Checks the hit status of every block in the given array.
     * @param blockIds Block array to check.
     * @return A pair:
     *          first:  hit-status array, same length and order as the
     *                  input; 1 means the block can be read via this
     *                  Store (this Store or one below it), 0 means
     *                  miss, other values are reserved
     *          second: whether the missed blocks can be prefetched from
     *                  the stores below
     */
    virtual std::pair<std::vector<std::uint8_t>, bool> Lookup(
        const std::vector<BlockId>& blockIds) = 0;

    /**
     * @brief Checks block hits in order.
     * @param blockIds Block array to check.
     * @return A pair: the largest index of the run of consecutive hits
     *         from the front, -1 when nothing hits, and the prefetch
     *         flag in the sense of Lookup.
     */
    virtual std::pair<std::int64_t, bool> LookupOnPrefix(const std::vector<BlockId>& blockIds) = 0;

    /**
     * @brief Finds the deepest hit in the given array.
     * @param blockIds Block array to check.
     * @return A pair: the largest index among all hit blocks, with no
     *         consecutiveness required, -1 when nothing hits, and the
     *         prefetch flag in the sense of Lookup.
     */
    virtual std::pair<std::int64_t, bool> LookupOnReverse(const std::vector<BlockId>& blockIds) = 0;

    /**
     * @brief Refreshes the recency of the given blocks.
     * @param blockIds Block array whose recency to refresh.
     */
    virtual void Touch(const std::vector<BlockId>& blockIds) = 0;

    // ------------------------------------------------------------------
    // window plane
    // ------------------------------------------------------------------

    /**
     * @brief Prepares a load job over the given keys.
     * @param keys Block array to load.
     * @return The job plan, or an error when any key is unreadable.
     */
    virtual Expected<JobPlan> PrepareLoad(std::vector<BlockId> keys) = 0;

    /**
     * @brief Prepares a dump job over the given keys.
     * @param keys Block array to dump.
     * @return The job plan; declined keys are absent from it.
     */
    virtual Expected<JobPlan> PrepareDump(std::vector<BlockId> keys) = 0;

    /**
     * @brief Prepares a prefetch job over the given keys.
     * @param keys Block array to prefetch.
     * @return The job plan; declined keys are absent from it.
     */
    virtual Expected<JobPlan> PreparePrefetch(std::vector<BlockId> keys)
    {
        return JobPlan{{}, {}};  // default: no prefetch
    }

    /**
     * @brief Prepares an offload job over the given keys.
     * @param keys Block array to offload.
     * @return The job plan; declined keys are absent from it.
     */
    virtual Expected<JobPlan> PrepareOffload(std::vector<BlockId> keys)
    {
        return JobPlan{{}, {}};  // default: no offload
    }

    /**
     * @brief Concludes the paired PrepareLoad.
     * @param keys The keys of the paired plan.
     * @param success Whether the load job succeeded.
     */
    virtual void FinishLoad(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Concludes the paired PrepareDump.
     * @param keys The keys of the paired plan.
     * @param success Whether the dump job succeeded.
     */
    virtual void FinishDump(const std::vector<BlockId>& keys, bool success) = 0;

    /**
     * @brief Concludes the paired PreparePrefetch.
     * @param keys The keys of the paired plan.
     * @param success Whether the prefetch job succeeded.
     */
    virtual void FinishPrefetch(const std::vector<BlockId>& keys, bool success) {}

    /**
     * @brief Concludes the paired PrepareOffload.
     * @param keys The keys of the paired plan.
     * @param success Whether the offload job succeeded.
     */
    virtual void FinishOffload(const std::vector<BlockId>& keys, bool success) {}

    // ------------------------------------------------------------------
    // data plane
    // ------------------------------------------------------------------

    /**
     * @brief Submits an asynchronous read job.
     * @param jobId Caller-allocated job id, unique until the job completes.
     * @param plan The plan from the paired PrepareLoad.
     * @param movement movement.payloads are the read destinations, entry
     *                 i for plan.keys[i]; the memory must remain valid
     *                 until the job completes.
     * @return Whether the job was accepted.
     */
    virtual Status Load(std::size_t jobId, JobPlan plan, Movement movement) = 0;

    /**
     * @brief Submits an asynchronous write job.
     * @param jobId Caller-allocated job id, unique until the job completes.
     * @param plan The plan from the paired PrepareDump.
     * @param movement movement.payloads are the write sources, entry i
     *                 for plan.keys[i]; the memory must remain valid
     *                 until the job completes.
     * @return Whether the job was accepted.
     */
    virtual Status Dump(std::size_t jobId, JobPlan plan, Movement movement) = 0;

    /**
     * @brief Submits an asynchronous prefetch job.
     * @param jobId Caller-allocated job id, unique until the job completes.
     * @param plan The plan from the paired PreparePrefetch.
     * @return Whether the job was accepted.
     */
    virtual Status Prefetch(std::size_t jobId, JobPlan plan) { return Status::Unsupported(); }

    /**
     * @brief Submits an asynchronous offload job.
     * @param jobId Caller-allocated job id, unique until the job completes.
     * @param plan The plan from the paired PrepareOffload.
     * @return Whether the job was accepted.
     */
    virtual Status Offload(std::size_t jobId, JobPlan plan) { return Status::Unsupported(); }

    /**
     * @brief Fetches the jobs completed since the last call.
     * @return One pair per completed job: (job id, succeeded).
     */
    virtual std::vector<std::pair<std::size_t, bool>> GetFinished() = 0;

    /**
     * @brief Blocks until the given job completes.
     * @param jobId Job id of an in-flight job.
     * @return Ok when the job succeeded, an error status otherwise.
     */
    virtual Status Wait(std::size_t jobId) = 0;
};

}  // namespace UC::Store
