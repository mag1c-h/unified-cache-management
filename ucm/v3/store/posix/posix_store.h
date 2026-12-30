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

#include <memory>
#include "posix_config.h"
#include "posix_finalizer.h"
#include "posix_fs.h"
#include "posix_prober.h"
#include "posix_reactor.h"
#include "posix_toucher.h"
#include "store.h"

namespace UC::Store {

class PosixStore : public Store {
public:
    Status Setup(const Dict& config) override;

    std::pair<std::vector<std::uint8_t>, bool> Lookup(const std::vector<BlockId>& keys) override;
    std::pair<std::int64_t, bool> LookupOnPrefix(const std::vector<BlockId>& keys) override;
    std::pair<std::int64_t, bool> LookupOnReverse(const std::vector<BlockId>& keys) override;
    void Touch(const std::vector<BlockId>& keys) override;

    Status PreLoad(const std::vector<BlockId>& keys) override;
    void PostLoad(const std::vector<BlockId>& keys, bool success) override;
    std::vector<BlockId> PreDump(const std::vector<BlockId>& keys) override;
    void PostDump(const std::vector<BlockId>& keys, bool success) override;

    Status Load(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override;
    Status Dump(std::uint64_t jobId, std::vector<BlockId> keys, std::vector<BlockPayload> payloads,
                JobResource resource) override;
    std::vector<std::pair<std::size_t, bool>> GetFinished() override;
    Status Wait(std::size_t jobId) override;

private:
    Status MakeProber();
    Status MakeToucher();
    Status MakeFinalizer();
    Status MakeReactor();

    PosixConfig cfg_;
    std::unique_ptr<PosixFs> fs_;
    std::unique_ptr<PosixProber> prober_;
    std::unique_ptr<PosixToucher> toucher_;
    std::unique_ptr<PosixFinalizer> finalizer_;
    std::unique_ptr<PosixReactor> reactor_;
};

}  // namespace UC::Store
