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
#include "cache_scheduler.h"
#include "logger.h"
#include "policy/replacement_policy_registry.h"

namespace UC::Store {

namespace {

enum class SlotState : std::uint8_t { Missing, LoadReserved, DumpReserved, Ready };

#define SlotReady(slot) ((slot) && (slot)->state == static_cast<std::uint8_t>(SlotState::Ready))
#define SlotPresent(slot) ((slot) && (slot)->state != static_cast<std::uint8_t>(SlotState::Missing))

}  // namespace

Status CacheScheduler::Setup(const CacheConfig& config)
{
    config_ = config;
    auto policy = ReplacementPolicyRegistry::Instance().Create(config_.replacementPolicy);
    if (!policy) {
        UC_ERROR("Setup failed: {}.", policy.Error().ToString());
        return policy.Error();
    }
    if (auto s = policy.Value()->OnSetup(config_.blockNumber); s.Failure()) {
        UC_ERROR("Setup failed: {}.", s.ToString());
        return s;
    }
    policy_ = std::unique_ptr<ReplacementPolicy>(std::move(policy.Value()));
    slots_.resize(config.blockNumber);
    for (auto& slot : slots_) { slot.state = static_cast<std::uint8_t>(SlotState::Missing); }
    freeSlots_.resize(config.blockNumber + 1);  // +1 to avoid modulo wraparound
    for (std::uint32_t i = 0; i < config.blockNumber; ++i) { PushFree(i); }
    config_ = std::move(config);
    return Status::Ok();
}

std::vector<std::uint8_t> CacheScheduler::Lookup(const std::vector<BlockId>& keys)
{
    std::vector<std::uint8_t> result;
    result.reserve(keys.size());
    for (const auto& key : keys) {
        auto slot = GetSlot(key);
        result.push_back(SlotReady(slot) ? 1 : 0);
    }
    return result;
}

std::vector<std::uint8_t> CacheScheduler::LookupOnPrefix(const std::vector<BlockId>& keys)
{
    std::vector<std::uint8_t> result(keys.size(), 0);
    std::size_t i = 0;
    for (const auto& key : keys) {
        auto slot = GetSlot(key);
        if (!SlotReady(slot)) { break; }
        result[i++] = 1;
    }
    return result;
}

std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>> CacheScheduler::LookupThrough(
    const std::vector<BlockId>& keys)
{
    if (!config_.lower) { return {Lookup(keys), std::vector<std::uint8_t>(keys.size(), 0)}; }
    const std::size_t n = keys.size();
    std::vector<std::uint8_t> local(n, 0);
    std::vector<std::uint8_t> lower(n, 0);
    std::vector<std::size_t> missIdx;
    missIdx.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        auto slot = GetSlot(keys[i]);
        if (SlotReady(slot)) {
            local[i] = 1;
        } else {
            missIdx.push_back(i);
        }
    }
    if (missIdx.empty()) { return {std::move(local), std::move(lower)}; }
    std::vector<BlockId> missIds;
    missIds.reserve(missIdx.size());
    for (std::size_t i : missIdx) { missIds.push_back(keys[i]); }
    const std::vector<std::uint8_t> verdict = config_.lower->Lookup(missIds);
    if (verdict.size() != missIdx.size()) {
        // A malformed lower verdict counts as none: this tier's stands alone.
        return {std::move(local), std::move(lower)};
    }
    for (std::size_t k = 0; k < missIdx.size(); ++k) {
        if (verdict[k] != 0) { lower[missIdx[k]] = 1; }
    }
    return {std::move(local), std::move(lower)};
}

std::pair<std::vector<std::uint8_t>, std::vector<std::uint8_t>>
CacheScheduler::LookupThroughOnPrefix(const std::vector<BlockId>& keys)
{
    if (!config_.lower) {
        return {LookupOnPrefix(keys), std::vector<std::uint8_t>(keys.size(), 0)};
    }
    const std::size_t n = keys.size();
    std::vector<std::uint8_t> local(n, 0);
    std::vector<std::uint8_t> lower(n, 0);
    std::vector<std::size_t> missIdx;
    missIdx.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        auto slot = GetSlot(keys[i]);
        if (SlotReady(slot)) {
            local[i] = 1;
        } else {
            missIdx.push_back(i);
        }
    }
    if (missIdx.empty()) { return {std::move(local), std::move(lower)}; }
    std::vector<BlockId> missIds;
    missIds.reserve(missIdx.size());
    for (std::size_t i : missIdx) { missIds.push_back(keys[i]); }
    // The lower store walks its own prefix and stops at its first miss:
    // only the misses it bridges can lie inside the readable run.
    const std::vector<std::uint8_t> run = config_.lower->LookupOnPrefix(missIds);
    std::size_t bridged = 0;
    if (run.size() == missIdx.size()) {
        while (bridged < missIdx.size() && run[bridged] != 0) { ++bridged; }
    }
    for (std::size_t k = 0; k < bridged; ++k) { lower[missIdx[k]] = 1; }
    // The run ends right before the first miss the lower store failed to bridge.
    const std::size_t stop = bridged < missIdx.size() ? missIdx[bridged] : n;
    for (std::size_t i = stop; i < n; ++i) { local[i] = 0; }
    return {std::move(local), std::move(lower)};
}

void CacheScheduler::Touch(const std::vector<BlockId>& keys)
{
    for (const auto& key : keys) {
        auto slot = blockToSlot_.find(key);
        if (slot == blockToSlot_.end()) { continue; }
        if (slots_[slot->second].state == static_cast<std::uint8_t>(SlotState::Ready)) {
            policy_->OnTouched(slot->second);
        }
    }
    if (config_.lower) { config_.lower->Touch(keys); }
}

void CacheScheduler::PushFree(std::uint32_t slot)
{
    if (freeHead_ == freeTail_) { return; }  // queue is full
    freeSlots_[freeTail_] = slot;
    freeTail_ = (freeTail_ + 1) % freeSlots_.size();
}

bool CacheScheduler::PopFree(std::uint32_t& slot)
{
    if (freeHead_ == freeTail_) { return false; }  // queue is empty
    slot = freeSlots_[freeHead_];
    freeHead_ = (freeHead_ + 1) % freeSlots_.size();
    return true;
}

std::optional<CacheScheduler::Slot> CacheScheduler::GetSlot(const BlockId& key) const
{
    auto it = blockToSlot_.find(key);
    if (it == blockToSlot_.end()) { return std::nullopt; }
    return slots_[it->second];
}

}  // namespace UC::Store
