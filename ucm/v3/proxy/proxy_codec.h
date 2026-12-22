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

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "status/status.h"
#include "store.h"
#include "type/block.h"

namespace UC::Proxy {

using UC::Store::Grant;

/**
 * @brief The packed wire shapes of the Python boundary: BlockId and
 *        Grant rows are 16 bytes, a mask one byte per request
 *        position. Pure C++, so the row rules are testable without
 *        pybind.
 */
namespace Codec {

inline constexpr std::size_t kRowBytes = 16;

static_assert(sizeof(BlockId) == kRowBytes, "the packed fast path copies raw 16-byte blocks");
static_assert(sizeof(Grant) == kRowBytes, "the packed fast path copies raw 16-byte grants");

inline Expected<std::vector<BlockId>> DecodeBlockIds(std::string_view blob)
{
    if (blob.size() % kRowBytes != 0) {
        return Status::InvalidParam("packed block ids: length must be a multiple of {} bytes",
                                    kRowBytes);
    }
    std::vector<BlockId> ids(blob.size() / kRowBytes);
    std::memcpy(ids.data(), blob.data(), blob.size());
    return ids;
}

inline Expected<std::vector<Grant>> DecodeGrants(std::string_view blob, std::size_t keyCount)
{
    if (blob.size() % kRowBytes != 0) {
        return Status::InvalidParam("packed grants: length must be a multiple of {} bytes",
                                    kRowBytes);
    }
    const std::size_t rows = blob.size() / kRowBytes;
    if (rows != 0 && rows != keyCount) {
        return Status::InvalidParam("packed grants: {} rows for {} keys: empty or one per key",
                                    rows, keyCount);
    }
    std::vector<Grant> grants(rows);
    std::memcpy(grants.data(), blob.data(), blob.size());
    return grants;
}

inline void EncodeBlockIds(const std::vector<BlockId>& ids, char* out) noexcept
{
    std::memcpy(out, ids.data(), ids.size() * kRowBytes);
}

inline void EncodeGrants(const std::vector<Grant>& grants, char* out) noexcept
{
    std::memcpy(out, grants.data(), grants.size() * kRowBytes);
}

/**
 * @brief Derives the plan's positional mask over its request: out[i] is
 *        1 when position i was accepted, 0 when declined or folded away
 *        as a duplicate; InvalidParam when the plan's keys are not the
 *        request's keys in request order.
 */
inline Status DeriveMask(std::string_view request, const std::vector<BlockId>& planKeys,
                         std::uint8_t* out)
{
    if (request.size() % kRowBytes != 0) {
        return Status::InvalidParam("packed block ids: length must be a multiple of {} bytes",
                                    kRowBytes);
    }
    const std::size_t count = request.size() / kRowBytes;
    const auto* rows = reinterpret_cast<const std::byte*>(request.data());
    std::size_t accepted = 0;
    for (std::size_t i = 0; i < count; ++i) {
        if (accepted < planKeys.size() && planKeys[accepted] == rows + i * kRowBytes) {
            out[i] = 1;
            ++accepted;
        } else {
            out[i] = 0;
        }
    }
    if (accepted != planKeys.size()) {
        return Status::InvalidParam("plan keys are not the request's keys in request order");
    }
    return Status::Ok();
}

}  // namespace Codec

}  // namespace UC::Proxy
