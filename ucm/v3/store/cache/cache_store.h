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

#include "store.h"
#include "tierable.h"

namespace UC::Store {

class CacheStore : public Store, public Tierable {
public:
    CacheStore() = default;
    ~CacheStore() override = default;

    Status Setup(const Dict& config) override { return Status::Unsupported(); }

    std::vector<std::uint8_t> Lookup(const std::vector<BlockId>& keys) override
    {
        return std::vector<std::uint8_t>(keys.size(), 0);
    }
    std::vector<std::uint8_t> LookupOnPrefix(const std::vector<BlockId>& keys) override
    {
        return std::vector<std::uint8_t>(keys.size(), 0);
    }
    std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThrough(
        const std::vector<BlockId>& keys) override
    {
        return {std::vector<std::uint8_t>(keys.size(), 0),
                std::vector<std::uint8_t>(keys.size(), 0)};
    }
    std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThroughOnPrefix(
        const std::vector<BlockId>& keys) override
    {
        return {std::vector<std::uint8_t>(keys.size(), 0),
                std::vector<std::uint8_t>(keys.size(), 0)};
    }
    void Touch(const std::vector<BlockId>& keys) override {}

    Status PreLoad(const std::vector<BlockId>& keys) override { return Status::Unsupported(); }
    Expected<JobPlan> PreLoadGrant(const std::vector<BlockId>& keys) override
    {
        return Status::Unsupported();
    }
    void PostLoad(const std::vector<BlockId>& keys, bool success) override {}
    std::vector<BlockId> PreDump(const std::vector<BlockId>& keys) override { return {}; }
    JobPlan PreDumpGrant(const std::vector<BlockId>& keys) override { return JobPlan{}; }
    void PostDump(const std::vector<BlockId>& keys, bool success) override {}

    Expected<std::vector<BlockId>> PrePrefetch(const std::vector<BlockId>& keys) override
    {
        return Status::Unsupported();
    }
    Expected<JobPlan> PrePrefetchGrant(const std::vector<BlockId>& keys) override
    {
        return Status::Unsupported();
    }
    void PostPrefetch(const std::vector<BlockId>& keys, bool success) override {}
    std::vector<BlockId> PreOffload() override { return {}; }
    JobPlan PreOffloadGrant() override { return JobPlan{}; }
    void PostOffload(const std::vector<BlockId>& keys, bool success) override {}

    Status Load(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status LoadGrant(std::uint64_t jobId, JobPlan plan, std::vector<BlockPayload> payloads,
                     JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status Dump(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status DumpGrant(std::uint64_t jobId, JobPlan plan, std::vector<BlockPayload> payloads,
                     JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status Prefetch(std::uint64_t jobId, std::vector<BlockId> keys, JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status PrefetchGrant(std::uint64_t jobId, JobPlan plan, JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status Offload(std::uint64_t jobId, std::vector<BlockId> keys, JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status OffloadGrant(std::uint64_t jobId, JobPlan plan, JobResource resource) override
    {
        return Status::Unsupported();
    }
    std::vector<std::pair<std::size_t, bool>> GetFinished() override { return {}; }
    Status Wait(std::size_t jobId) override { return Status::Unsupported(); }

    Tierable* AsTierable() override { return this; }
};

}  // namespace UC::Store
