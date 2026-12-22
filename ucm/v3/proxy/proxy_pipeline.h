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

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>
#include "proxy_interface.h"
#include "proxy_store.h"
#include "status/status.h"
#include "store.h"
#include "type/dict.h"

namespace UC::Proxy {

/**
 * @brief An assembled Store pipeline. Spec is "'|'-separated layer
 *        names, head first"; one and the same merged dict configures
 *        every layer. Two passes create it -- all instances first, then
 *        bottom-up setup -- and teardown is head first on every path:
 *        each layer holds a raw pointer to the one below it.
 */
class Pipeline final {
public:
    using StoreFactory =
        std::function<Expected<std::unique_ptr<StoreHandle>>(const std::string& name)>;

    /** Assembles the pipeline over the built-in plugin factory. */
    static Expected<std::unique_ptr<Pipeline>> Create(const std::string& spec, const Dict& merged)
    {
        return Create(spec, merged, DefaultFactory());
    }

    static Expected<std::unique_ptr<Pipeline>> Create(const std::string& spec, const Dict& merged,
                                                      const StoreFactory& factory)
    {
        auto names = ParseSpec(spec);
        if (!names) { return names.Error(); }

        constexpr std::size_t kDirectIoAlignment = 4096;
        Dict normalized = merged;
        std::size_t blockSize{0};
        normalized.Get("block_size", blockSize, Dict::Optional, Dict::Positive);
        if (Status st = normalized.Result(); st.Failure()) { return st; }
        if (blockSize != 0) {
            const std::size_t aligned =
                (blockSize + kDirectIoAlignment - 1) & ~(kDirectIoAlignment - 1);
            if (aligned > static_cast<std::size_t>(INT64_MAX)) {
                return Status::InvalidParam("pipeline: block size {} supports no {}-byte alignment",
                                            blockSize, kDirectIoAlignment);
            }
            normalized.Set("block_size", static_cast<std::int64_t>(aligned));
        }

        std::unique_ptr<Pipeline> pipeline{new Pipeline()};
        // Pass 1: create every layer, head first; nothing is set up yet.
        for (const auto& name : names.Value()) {
            auto handle = factory(name);
            if (!handle) { return handle.Error(); }
            if (handle.Value()->Get() == nullptr) {
                return Status::InvalidParam("pipeline: layer '{}' has no store instance", name);
            }
            pipeline->layers_.push_back(std::move(handle.Value()));
        }
        // Pass 2: set up bottom-up; a non-tail layer finds the layer
        // below it under the "__ucm_lower_store__" pointer key.
        for (std::size_t i = pipeline->layers_.size(); i-- > 0;) {
            Dict layerConfig = normalized;
            if (i + 1 < pipeline->layers_.size()) {
                layerConfig.Set("__ucm_lower_store__", pipeline->layers_[i + 1]->Get());
            }
            if (Status st = pipeline->layers_[i]->Get()->Setup(layerConfig); st.Failure()) {
                return Status::InvalidParam("pipeline: layer '{}' setup failed: {}",
                                            names.Value()[i], st.ToString());
            }
        }
        return pipeline;
    }

    ~Pipeline()
    {
        // Head dies first: every layer holds a raw pointer to the layer
        // below it, so all users go before the used.
        for (auto& layer : layers_) { layer.reset(); }
    }

    Pipeline(const Pipeline&) = delete;
    Pipeline& operator=(const Pipeline&) = delete;

    /** The head layer: the only Store the proxy's callers ever touch. */
    Store* Head() const { return layers_.front()->Get(); }

private:
    Pipeline() = default;

    static Expected<std::vector<std::string>> ParseSpec(const std::string& spec)
    {
        const auto normalize = [](std::string text) {
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
                text.erase(text.begin());
            }
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
                text.erase(text.end() - 1);
            }
            for (char& c : text) {
                c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            }
            return text;
        };

        std::vector<std::string> names;
        std::unordered_set<std::string> seen;
        std::size_t begin = 0;
        while (true) {
            const std::size_t bar = spec.find('|', begin);
            std::string segment =
                spec.substr(begin, bar == std::string::npos ? std::string::npos : bar - begin);
            segment = normalize(std::move(segment));
            if (segment.empty()) {
                return Status::InvalidParam("pipeline spec '{}': empty layer name", spec);
            }
            if (!seen.insert(segment).second) {
                return Status::InvalidParam("pipeline spec '{}': duplicate layer '{}'", spec,
                                            segment);
            }
            names.push_back(std::move(segment));
            if (bar == std::string::npos) { break; }
            begin = bar + 1;
        }
        return names;
    }

    static StoreFactory DefaultFactory()
    {
        return [](const std::string& name) -> Expected<std::unique_ptr<StoreHandle>> {
            auto opened = PluginStoreHandle::Open(name);
            if (!opened) { return opened.Error(); }
            return std::move(opened.Value());
        };
    }

    std::vector<std::unique_ptr<StoreHandle>> layers_;  // head first
};

/**
 * @brief Scheduler of a pipeline: the metadata plane of the head Store,
 *        plus the offload pump -- settled dumps accumulate as the pending
 *        set, a plan drains it (declined keys are dropped: the head had
 *        its say), a failed offload re-queues its keys.
 */
class ProxyScheduler final : public Scheduler {
public:
    explicit ProxyScheduler(Store* head) : head_{head} {}

    std::pair<std::vector<std::uint8_t>, bool> Lookup(const std::vector<BlockId>& blockIds) override
    {
        return head_->Lookup(blockIds);
    }

    std::pair<std::int64_t, bool> LookupOnPrefix(const std::vector<BlockId>& blockIds) override
    {
        return head_->LookupOnPrefix(blockIds);
    }

    std::pair<std::int64_t, bool> LookupOnReverse(const std::vector<BlockId>& blockIds) override
    {
        return head_->LookupOnReverse(blockIds);
    }

    void Touch(const std::vector<BlockId>& blockIds) override { head_->Touch(blockIds); }

    Expected<JobPlan> PrepareLoad(std::vector<BlockId> keys) override
    {
        return head_->PrepareLoad(std::move(keys));
    }

    void FinishLoad(const std::vector<BlockId>& keys, bool success) override
    {
        head_->FinishLoad(keys, success);
    }

    Expected<JobPlan> PrepareDump(std::vector<BlockId> keys) override
    {
        return head_->PrepareDump(std::move(keys));
    }

    void FinishDump(const std::vector<BlockId>& keys, bool success) override
    {
        head_->FinishDump(keys, success);
        // A settled dump is a demotion candidate.
        if (success) { pendingOffload_.insert(keys.begin(), keys.end()); }
    }

    Expected<JobPlan> PreparePrefetch(std::vector<BlockId> keys) override
    {
        return head_->PreparePrefetch(std::move(keys));
    }

    void FinishPrefetch(const std::vector<BlockId>& keys, bool success) override
    {
        head_->FinishPrefetch(keys, success);
    }

    Expected<JobPlan> PrepareOffload() override
    {
        std::vector<BlockId> offered(pendingOffload_.begin(), pendingOffload_.end());
        auto plan = head_->PrepareOffload(std::move(offered));
        if (plan) { pendingOffload_.clear(); }
        return plan;
    }

    void FinishOffload(const std::vector<BlockId>& keys, bool success) override
    {
        head_->FinishOffload(keys, success);
        // A failed demotion returns to the pending set: a later pump offers it again.
        if (!success) { pendingOffload_.insert(keys.begin(), keys.end()); }
    }

private:
    Store* head_;
    /* dumped, not yet demoted */
    std::unordered_set<BlockId> pendingOffload_;
};

/**
 * @brief Worker of a pipeline: the data plane of the head Store, every
 *        method a plain forward; a refusal surfaces unchanged, never a
 *        synthesized completion.
 */
class ProxyWorker final : public Worker {
public:
    explicit ProxyWorker(Store* head) : head_{head} {}

    Status Load(std::size_t jobId, JobPlan plan, Movement movement) override
    {
        return head_->Load(jobId, std::move(plan), std::move(movement));
    }

    Status Dump(std::size_t jobId, JobPlan plan, Movement movement) override
    {
        return head_->Dump(jobId, std::move(plan), std::move(movement));
    }

    Status Prefetch(std::size_t jobId, JobPlan plan) override
    {
        return head_->Prefetch(jobId, std::move(plan));
    }

    Status Offload(std::size_t jobId, JobPlan plan) override
    {
        return head_->Offload(jobId, std::move(plan));
    }

    std::vector<std::pair<std::size_t, bool>> GetFinished() override
    {
        return head_->GetFinished();
    }

    Status Wait(std::size_t jobId) override { return head_->Wait(jobId); }

private:
    Store* head_;
};

}  // namespace UC::Proxy
