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

#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>
#include "cache_config.h"
#include "policy/replacement_policy.h"

namespace UC::Store {

class CacheScheduler {
public:
    Status Setup(const CacheConfig& config);
    std::vector<std::uint8_t> Lookup(const std::vector<BlockId>& keys);
    std::vector<std::uint8_t> LookupOnPrefix(const std::vector<BlockId>& keys);
    std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThrough(
        const std::vector<BlockId>& keys);
    std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> LookupThroughOnPrefix(
        const std::vector<BlockId>& keys);
    void Touch(const std::vector<BlockId>& keys);

    Expected<JobPlan> PreLoadGrant(const std::vector<BlockId>& keys);
    void PostLoad(const std::vector<BlockId>& keys, bool success);
    JobPlan PreDumpGrant(const std::vector<BlockId>& keys);
    void PostDump(const std::vector<BlockId>& keys, bool success);

private:
    struct Slot {
        BlockId key{};
        std::uint8_t state{0};
        std::uint8_t version{0};
    };

    void PushFree(std::uint32_t slot);
    bool PopFree(std::uint32_t& slot);
    bool PopQuarantine(std::uint32_t& slot);
    std::optional<Slot> GetSlot(const BlockId& key) const;
    Expected<std::uint32_t> ReserveOne(const BlockId& key, std::uint8_t state);
    bool PostOneLoad(const BlockId& key, bool success, bool poison);
    void RevertLoad(const std::vector<BlockId>& keys);

    CacheConfig config_;
    std::unique_ptr<ReplacementPolicy> policy_;
    std::unordered_map<BlockId, std::uint32_t> blockToSlot_;
    std::vector<Slot> slots_;
    std::unordered_map<std::uint32_t, std::uint32_t> pins_;
    std::vector<std::uint32_t> freeSlots_;
    std::uint32_t freeHead_{0};
    std::uint32_t freeTail_{0};
    std::deque<std::pair<std::uint32_t, std::chrono::steady_clock::time_point>> quarantine_;
};

}  // namespace UC::Store
