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

namespace UC::Store {

class PosixStore : public Store {
public:
    PosixStore() = default;
    ~PosixStore() override = default;

    Status Setup(const Dict& config) override { return Status::Unsupported(); }

    std::pair<std::vector<std::uint8_t>, bool> Lookup(const std::vector<BlockId>& keys) override
    {
        std::vector<std::uint8_t> hits(keys.size(), 0);
        return {std::move(hits), false};
    }
    std::pair<std::int64_t, bool> LookupOnPrefix(const std::vector<BlockId>& keys) override
    {
        return {-1, false};
    }
    std::pair<std::int64_t, bool> LookupOnReverse(const std::vector<BlockId>& keys) override
    {
        return {-1, false};
    }
    void Touch(const std::vector<BlockId>& keys) override {}

    Status PreLoad(const std::vector<BlockId>& keys) override { return Status::Unsupported(); }
    void PostLoad(const std::vector<BlockId>& keys, bool success) override {}
    std::vector<BlockId> PreDump(const std::vector<BlockId>& keys) override { return {}; }
    void PostDump(const std::vector<BlockId>& keys, bool success) override {}

    Status Load(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override
    {
        return Status::Unsupported();
    }
    Status Dump(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override
    {
        return Status::Unsupported();
    }
    std::vector<std::pair<std::size_t, bool>> GetFinished() override { return {}; }
    Status Wait(std::size_t jobId) override { return Status::Unsupported(); }
};

}  // namespace UC::Store
