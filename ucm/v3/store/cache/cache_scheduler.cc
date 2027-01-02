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
#include <chrono>
#include "cache_codec.h"
#include "logger.h"
#include "policy/replacement_policy_registry.h"

namespace UC::Store {

namespace {

constexpr std::uint8_t kSlotStateMissing = 0;
constexpr std::uint8_t kSlotStateLoadReserved = 1;
constexpr std::uint8_t kSlotStateDumpReserved = 2;
constexpr std::uint8_t kSlotStateReady = 3;

#define SlotReady(slot) ((slot) && (slot)->state == kSlotStateReady)
#define SlotPresent(slot) ((slot) && (slot)->state != kSlotStateMissing)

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
    for (auto& slot : slots_) { slot.state = kSlotStateMissing; }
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
        if (slots_[slot->second].state == kSlotStateReady) { policy_->OnTouched(slot->second); }
    }
    if (config_.lower) { config_.lower->Touch(keys); }
}

Expected<JobPlan> CacheScheduler::PreLoadGrant(const std::vector<BlockId>& keys)
{
    JobPlan plan;
    plan.keys.reserve(keys.size());
    plan.grants.reserve(keys.size());
    std::vector<BlockId> miss;
    for (const auto& key : keys) {
        auto slot = blockToSlot_.find(key);
        if (slot == blockToSlot_.end()) {
            if (!config_.lower) {
                UC_ERROR("Block {} not found in cache.", key.ToString());
                RevertLoad(plan.keys);
                return Status::Retry("block {} not found in cache", key.ToString());
            }
            auto newSlot = ReserveOne(key, kSlotStateLoadReserved);
            if (!newSlot) {
                UC_ERROR("Failed to reserve slot for block {}: {}.", key.ToString(),
                         newSlot.Error().ToString());
                RevertLoad(plan.keys);
                return Status::Retry("failed to reserve slot for block {}: {}", key.ToString(),
                                     newSlot.Error().ToString());
            }
            miss.push_back(key);
            plan.keys.push_back(key);
            plan.grants.push_back(CacheCodec::EncodeGrant(newSlot.Value(), false, true,
                                                          slots_[newSlot.Value()].version));
            continue;
        }
        if (slots_[slot->second].state == kSlotStateReady) {
            ++pins_[slot->second];
            plan.keys.push_back(key);
            plan.grants.push_back(
                CacheCodec::EncodeGrant(slot->second, true, false, slots_[slot->second].version));
            continue;
        }
        if (slots_[slot->second].state == kSlotStateLoadReserved) {
            ++pins_[slot->second];
            plan.keys.push_back(key);
            plan.grants.push_back(
                CacheCodec::EncodeGrant(slot->second, false, false, slots_[slot->second].version));
            continue;
        }
        UC_ERROR("Unexpected state for block {}: {}.", key.ToString(), slots_[slot->second].state);
        RevertLoad(plan.keys);
        return Status::Retry("block {} is in an unexpected state {}", key.ToString(),
                             slots_[slot->second].state);
    }
    if (miss.empty()) { return plan; }
    if (auto s = config_.lower->PreLoad(miss); s.Failure()) {
        UC_ERROR("Lower store failed: {}.", s.ToString());
        RevertLoad(plan.keys);
        return Status::Retry("lower store failed: {}", s.ToString());
    }
    return plan;
}

void CacheScheduler::PostLoad(const std::vector<BlockId>& keys, bool success)
{
    std::vector<BlockId> concluded;
    concluded.reserve(keys.size());
    for (const auto& key : keys) {
        if (PostOneLoad(key, success, true)) { concluded.push_back(key); }
    }
    if (!concluded.empty() && config_.lower) { config_.lower->PostLoad(concluded, success); }
}

JobPlan CacheScheduler::PreDumpGrant(const std::vector<BlockId>& keys)
{
    JobPlan plan;
    plan.keys.reserve(keys.size());
    plan.grants.reserve(keys.size());
    for (const auto& key : keys) {
        auto slot = blockToSlot_.find(key);
        if (slot != blockToSlot_.end()) { continue; }
        auto newSlot = ReserveOne(key, kSlotStateDumpReserved);
        if (!newSlot) {
            UC_WARN("Failed to reserve slot for block {}: {}.", key.ToString(),
                    newSlot.Error().ToString());
            continue;
        }
        plan.keys.push_back(key);
        plan.grants.push_back(
            CacheCodec::EncodeGrant(newSlot.Value(), false, true, slots_[newSlot.Value()].version));
    }
    return plan;
}

void CacheScheduler::PostDump(const std::vector<BlockId>& keys, bool success)
{
    for (const auto& key : keys) {
        auto slot = blockToSlot_.find(key);
        if (slot == blockToSlot_.end()) { continue; }
        const auto index = slot->second;
        auto& entry = slots_[index];
        if (entry.state != kSlotStateDumpReserved) { continue; }
        auto pin = pins_.find(index);
        if (pin == pins_.end()) {
            UC_WARN(
                "Dump window of block {} was closed elsewhere: slot {} is stranded in state {}.",
                key.ToString(), index, entry.state);
            continue;
        }
        if (--pin->second > 0) { continue; }  // later windows still pin the slot
        pins_.erase(pin);                     // the last window closed: the pin drops with it
        if (success) {
            entry.state = kSlotStateReady;
            policy_->OnAdmitted(index);
        } else {
            entry.state = kSlotStateMissing;
            blockToSlot_.erase(slot);
            if (config_.isolationMs > 0) {
                quarantine_.emplace_back(index, std::chrono::steady_clock::now() +
                                                    std::chrono::milliseconds(config_.isolationMs));
            } else {
                PushFree(index);
            }
        }
    }
}

void CacheScheduler::PushFree(std::uint32_t slot)
{
    // The ring holds at most blockNumber entries in blockNumber + 1 cells, so
    // the tail can never wrap onto the head: the push needs no fullness guard.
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

// One shared duration keeps the deque in deadline order: the front is the earliest.
bool CacheScheduler::PopQuarantine(std::uint32_t& slot)
{
    if (quarantine_.empty()) { return false; }
    if (std::chrono::steady_clock::now() < quarantine_.front().second) { return false; }
    slot = quarantine_.front().first;
    quarantine_.pop_front();
    return true;
}

std::optional<CacheScheduler::Slot> CacheScheduler::GetSlot(const BlockId& key) const
{
    auto it = blockToSlot_.find(key);
    if (it == blockToSlot_.end()) { return std::nullopt; }
    return slots_[it->second];
}

Expected<std::uint32_t> CacheScheduler::ReserveOne(const BlockId& key, std::uint8_t state)
{
    std::uint32_t slot = 0;
    // A free slot first, an expired withheld one next, a published victim last.
    if (!PopFree(slot) && !PopQuarantine(slot)) {
        // One published slot is recycled through the replacement policy,
        // with every open window's pin respected.
        auto victim = policy_->SelectVictim(PinnedView{pins_});
        if (!victim) { return victim.Error(); }
        const std::uint32_t candidate = victim.Value();
        // The policy's bookkeeping mirrors this scheduler's own calls, so an
        // answer outside the published set is a diverged plugin, not a stale
        // view to retry through: there is no one to race with, so it is
        // surfaced instead of being retried away.
        if (candidate >= slots_.size() || slots_[candidate].state != kSlotStateReady ||
            pins_.find(candidate) != pins_.end()) {
            return Status::Internal(
                "replacement policy '{}' answered slot {} outside the published set",
                config_.replacementPolicy, candidate);
        }
        blockToSlot_.erase(slots_[candidate].key);
        policy_->OnReleased(candidate);
        slot = candidate;
    }
    slots_[slot].key = key;
    slots_[slot].state = state;
    ++slots_[slot].version;
    ++pins_[slot];  // the reservation opens the slot's first window
    blockToSlot_[key] = slot;
    return slot;
}

bool CacheScheduler::PostOneLoad(const BlockId& key, bool success, bool poison)
{
    auto slot = blockToSlot_.find(key);
    if (slot == blockToSlot_.end()) { return false; }
    const std::uint32_t index = slot->second;
    auto& entry = slots_[index];
    auto pin = pins_.find(index);
    if (pin == pins_.end()) { return false; }  // no window of this key is open
    if (--pin->second > 0) { return false; }   // later windows still pin the slot
    pins_.erase(pin);                          // the last window closed: the pin drops with it
    if (entry.state != kSlotStateLoadReserved) { return false; }  // a read window: pin only
    // The last window on the reservation closed, so the fill's verdict
    // settles the slot: published under the policy, or handed back whole.
    if (success) {
        entry.state = kSlotStateReady;
        policy_->OnAdmitted(index);
    } else {
        entry.state = kSlotStateMissing;
        blockToSlot_.erase(slot);
        // The failed fill's tail may still be landing in the slot: withheld
        // for one isolation window instead of freed.
        if (poison && config_.isolationMs > 0) {
            quarantine_.emplace_back(index, std::chrono::steady_clock::now() +
                                                std::chrono::milliseconds(config_.isolationMs));
        } else {
            PushFree(index);
        }
    }
    return true;
}

void CacheScheduler::RevertLoad(const std::vector<BlockId>& keys)
{
    // Concludes the windows this grant opened with failure: no plan came
    // back, so the pool must read as if the call never happened. The lower
    // windows stay untouched -- a failed grant opens none below.
    for (const auto& key : keys) { (void)PostOneLoad(key, false, false); }  // no fill dispatched
}

}  // namespace UC::Store
